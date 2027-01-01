{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE NamedFieldPuns #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TupleSections #-}

module AgentTests.LeaseStoreTests (leaseStoreTests) where

import Control.Exception (IOException, catch, finally)
import Control.Monad
import Data.ByteString.Char8 (ByteString)
import Data.List (sortOn)
import Data.Text (Text)
import Data.Time.Calendar (fromGregorian)
import Data.Time.Clock (UTCTime (..))
import Database.SQLite.Simple (Only (..), Query)
import Simplex.Messaging.Agent.Lease.Protocol (Epoch (..), noEpoch)
import Simplex.Messaging.Agent.Store (createStore)
import Simplex.Messaging.Agent.Store.Migrations.App (appMigrations)
import Simplex.Messaging.Agent.Store.SQLite
import Simplex.Messaging.Agent.Store.SQLite.Common (DBStore, withTransaction)
import qualified Simplex.Messaging.Agent.Store.SQLite.DB as DB
import Simplex.Messaging.Agent.Store.SQLite.Lease
import Simplex.Messaging.Agent.Store.Shared
import Data.Word (Word32)
import System.Directory (removeFile)
import System.Random (randomIO)
import Test.Hspec hiding (fit, it)
import Util

testDB :: FilePath
testDB = "tests/tmp/test_agent_lease.db"

leaseStoreTests :: Spec
leaseStoreTests = around withDB $ do
  describe "second list of migrations" $ do
    it "should create both schemas in a new database" testNewDatabase
    it "should ask to upgrade a database that has the main schema only" testUpgradeMainOnly
    it "should accept a main migration added after the lease migrations" testMainMigrationAfterLease
    it "should leave a database that the main list alone can open" testOpenWithoutLease
    it "should remove the lease tables and restore the main schema" testLeaseDown
  describe "held connections" $ do
    it "should hold a connection unless told otherwise" testConnHolds
    it "should remove rows of deleted connections" testOrphans
    it "should give the device connections of one user only, and not of deleted connections" testUserDeviceConns
    it "should keep the notice of a forced takeover of a connection that the device does not have while its user is there" testLeaseNotices
    it "should compare a grant with the notice of a newer chain, not with the epoch of the lease of an older one" testLeaseBoundsChain
    it "should keep apart the parts of two grants of a device with the same epoch in different chains" testGrantPartsChain
    it "should say where the parts of a grant are from the store" testLeaseGrantState
    it "should keep the requests and probes to a device until a message of it, and not after its connection was deleted" testLeaseRequestCounts
    it "should keep the dirty mark of a connection with its lease and over a restart until it is cleared" testSendDirty

-- a new file name for every test: reusing one name fails with SQLite IO errors in some environments (see SQLiteTests)
withDB :: (DBOpts -> IO a) -> IO a
withDB test = do
  r <- randomIO :: IO Word32
  let f = testDB <> show r
      remove = forM_ ["", "-wal", "-shm"] $ \ext -> removeFile (f <> ext) `catch` \(_ :: IOException) -> pure ()
  test (DBOpts f [] "" False True DB.TQOff) `finally` remove

cfg :: MigrationConfirmation -> MigrationConfig
cfg c = MigrationConfig c Nothing

tables :: DBStore -> IO [Text]
tables st = withTransaction st $ \db ->
  map fromOnly <$> DB.query_ db "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name"

schema :: DBStore -> IO [(Text, Maybe Text)]
schema st = withTransaction st $ \db -> DB.query_ db "SELECT name, sql FROM sqlite_master ORDER BY name"

applied :: DBStore -> Query -> IO [String]
applied st table = withTransaction st $ \db ->
  map fromOnly <$> DB.query_ db ("SELECT name FROM " <> table <> " ORDER BY name")

leaseTables :: [Text]
leaseTables = ["conn_leases", "device_conns", "lease_db_identity", "lease_device", "lease_grant_parts", "lease_grants", "lease_log", "lease_migrations", "lease_notices", "lease_request_probes", "lease_requests_sent", "lease_snd_taken", "lease_user_devices", "lease_users_left"]

testNewDatabase :: DBOpts -> IO ()
testNewDatabase opts = do
  Right st <- createStore opts $ cfg MCError
  ts <- tables st
  filter (`elem` leaseTables) ts `shouldBe` leaseTables
  applied st "migrations" `shouldReturn` map name appMigrations
  applied st leaseMigrationsTable `shouldReturn` map name leaseMigrations
  closeDBStore st
  -- opening it again changes nothing
  Right st' <- createStore opts $ cfg MCError
  tables st' `shouldReturn` ts
  closeDBStore st'

testUpgradeMainOnly :: DBOpts -> IO ()
testUpgradeMainOnly opts = do
  Right st <- createDBStore opts appMigrations $ cfg MCError
  ts <- tables st
  closeDBStore st
  Left (MEUpgrade ms) <- createStore opts $ cfg MCError
  map upName ms `shouldBe` map name leaseMigrations
  Right st' <- createStore opts $ cfg MCYesUp
  ts' <- tables st'
  filter (`notElem` ts) ts' `shouldBe` leaseTables
  closeDBStore st'

-- This is the case that a lease migration in the main list would fail (MTREDifferent):
-- the main list is compared with the database by position.
testMainMigrationAfterLease :: DBOpts -> IO ()
testMainMigrationAfterLease opts = do
  Right st <- createStore opts $ cfg MCError
  closeDBStore st
  let later = Migration "m99990101_later" "CREATE TABLE later_upstream(x INTEGER) STRICT;" (Just "DROP TABLE later_upstream;")
      appMigrations' = appMigrations <> [later]
  Right st' <- createDBStore opts appMigrations' $ cfg MCYesUp
  Right st'' <- migrateLeaseSchema opts (cfg MCError) leaseMigrations st'
  applied st'' "migrations" `shouldReturn` map name appMigrations'
  applied st'' leaseMigrationsTable `shouldReturn` map name leaseMigrations
  closeDBStore st''

testOpenWithoutLease :: DBOpts -> IO ()
testOpenWithoutLease opts = do
  Right st <- createStore opts $ cfg MCError
  s <- schema st
  closeDBStore st
  Right st' <- createDBStore opts appMigrations $ cfg MCError
  schema st' `shouldReturn` s
  closeDBStore st'

testLeaseDown :: DBOpts -> IO ()
testLeaseDown opts = do
  Right st0 <- createDBStore opts appMigrations $ cfg MCError
  s0 <- schema st0
  closeDBStore st0
  Right st <- createStore opts $ cfg MCYesUp
  Left (MEDowngrade ms) <- migrateLeaseSchema opts (cfg MCYesUp) [] st
  ms `shouldBe` map name leaseMigrations
  Right st' <- createDBStore opts appMigrations $ cfg MCError
  Right st'' <- migrateLeaseSchema opts (cfg MCYesUpDown) [] st'
  applied st'' leaseMigrationsTable `shouldReturn` []
  -- the empty table of lease migrations stays
  withTransaction st'' (`DB.execute_` ("DROP TABLE " <> leaseMigrationsTable))
  schema st'' `shouldReturn` s0
  closeDBStore st''

testConnHolds :: DBOpts -> IO ()
testConnHolds opts = do
  Right st <- createStore opts $ cfg MCError
  withTransaction st $ \db -> do
    getConnHolds db "conn1" `shouldReturn` True
    setConnHolds db "conn1" False
    getConnHolds db "conn1" `shouldReturn` False
    getConnHolds db "conn2" `shouldReturn` True
    setConnHolds db "conn1" True
    getConnHolds db "conn1" `shouldReturn` True
    setConnHolds db "conn1" False
    deleteConnLease db "conn1"
    getConnHolds db "conn1" `shouldReturn` True
  closeDBStore st

-- The devices belong to one user of the agent: the connections of the other users are not fenced by them,
-- and a record that stays after its connection was deleted (with the user) does not count.
testUserDeviceConns :: DBOpts -> IO ()
testUserDeviceConns opts = do
  Right st <- createStore opts $ cfg MCError
  withTransaction st $ \db -> do
    DB.execute_ db "INSERT INTO users (user_id) VALUES (1)"
    DB.execute_ db "INSERT INTO users (user_id) VALUES (2)"
    DB.execute_ db "INSERT INTO connections (user_id, conn_id, conn_mode, smp_agent_version, duplex_handshake) VALUES (1, CAST('dev1' AS BLOB), 'INV', 1, 1)"
    DB.execute_ db "INSERT INTO connections (user_id, conn_id, conn_mode, smp_agent_version, duplex_handshake) VALUES (1, CAST('conn1' AS BLOB), 'INV', 1, 1)"
    DB.execute_ db "INSERT INTO connections (user_id, conn_id, conn_mode, smp_agent_version, duplex_handshake) VALUES (2, CAST('conn2' AS BLOB), 'INV', 1, 1)"
    setDeviceConn db "dev1" 1
    getDeviceConnIds db `shouldReturn` ["dev1"]
    getUserDeviceConnIds db 1 `shouldReturn` ["dev1"]
    getUserDeviceConnIds db 2 `shouldReturn` []
    getConnDeviceConnIds db "conn1" `shouldReturn` ["dev1"]
    getConnDeviceConnIds db "conn2" `shouldReturn` []
    -- the user is deleted with the connections; the record of the device connection stays
    DB.execute_ db "DELETE FROM users WHERE user_id = 1"
    getDeviceConn db "dev1" `shouldReturn` Just 1
    getDeviceConnIds db `shouldReturn` []
    getUserDeviceConnIds db 1 `shouldReturn` []
    getConnDeviceConnIds db "conn2" `shouldReturn` []
  closeDBStore st

-- E8, F9: the notice of a forced takeover of a connection that this device does not have. A grant is compared with
-- it (getLeaseBounds: a grant needs an epoch above the first and a chain not older than the second). It is kept and
-- read for the user of the device that sent it, stays when another user is deleted, and goes with its user.
testLeaseNotices :: DBOpts -> IO ()
testLeaseNotices opts = do
  Right st <- createStore opts $ cfg MCError
  withTransaction st $ \db -> do
    DB.execute_ db "INSERT INTO users (user_id) VALUES (1)"
    DB.execute_ db "INSERT INTO users (user_id) VALUES (2)"
    DB.execute_ db "INSERT INTO users (user_id) VALUES (3)"
    DB.execute_ db "INSERT INTO connections (user_id, conn_id, conn_mode, smp_agent_version, duplex_handshake) VALUES (2, CAST('conn2' AS BLOB), 'INV', 1, 1)"
    getLeaseBounds db 1 "conn1" `shouldReturn` (noEpoch, noEpoch)
    setLeaseNotice db 1 "conn1" e2
    -- an older notice does not replace a newer one
    setLeaseNotice db 1 "conn1" e1
    getLeaseNotice db 1 "conn1" `shouldReturn` e2
    getLeaseBounds db 1 "conn1" `shouldReturn` (e2, e2)
    -- not for another user, and no lease of the connection is written
    getLeaseBounds db 2 "conn1" `shouldReturn` (noEpoch, noEpoch)
    getConnHolds db "conn1" `shouldReturn` True
    setLeaseNotice db 3 "conn3" e1
    -- another user is deleted, with its connections
    DB.execute_ db "DELETE FROM connections WHERE user_id = 2"
    DB.execute_ db "DELETE FROM users WHERE user_id = 2"
    deleteOrphanConnLeases db
    getLeaseBounds db 1 "conn1" `shouldReturn` (e2, e2)
    getLeaseNotice db 3 "conn3" `shouldReturn` e1
    -- a user that is marked as deleted (its connections are deleted later)
    DB.execute_ db "UPDATE users SET deleted = 1 WHERE user_id = 3"
    deleteOrphanConnLeases db
    getLeaseNotice db 3 "conn3" `shouldReturn` noEpoch
    getLeaseBounds db 1 "conn1" `shouldReturn` (e2, e2)
    -- the user of the notice is deleted
    DB.execute_ db "DELETE FROM users WHERE user_id = 1"
    deleteOrphanConnLeases db
    getLeaseBounds db 1 "conn1" `shouldReturn` (noEpoch, noEpoch)
    -- a notice is removed when a grant was accepted
    setLeaseNotice db 4 "conn4" e1
    deleteLeaseNotice db 4 "conn4"
    getLeaseNotice db 4 "conn4" `shouldReturn` noEpoch
  closeDBStore st
  where
    e1 = Epoch 1 "device1"
    e2 = Epoch 2 "device2"

-- E9vf1 (E8, F28): what a grant is compared with when the lease of the connection stayed here after the connection
-- was deleted (its epoch is of the chain that this device knew then) and a notice of a forced takeover came after
-- that (lease_notices). The notice is the start of its chain. When it is newer than the chain of the lease, the epoch
-- known is the notice: the counter of the lease's epoch can be above the counters of the newer chain (each device
-- takes its epochs from its own view), and every grant of that chain would be refused.
testLeaseBoundsChain :: DBOpts -> IO ()
testLeaseBoundsChain opts = do
  Right st <- createStore opts $ cfg MCError
  withTransaction st $ \db -> do
    DB.execute_ db "INSERT INTO users (user_id) VALUES (1)"
    let bounds :: String -> ByteString -> (Epoch, Epoch) -> IO ()
        bounds check connId expected = ((check,) <$> getLeaseBounds db 1 connId) `shouldReturn` (check, expected)
    -- check 1: a lease of an older chain (counter 9) and the notice of a newer chain (counter 4)
    setConnLease db "conn1" ConnLease {holds = False, epoch = Epoch 9 "b", fe = Epoch 1 "a", fs = Epoch 1 "a"}
    setLeaseNotice db 1 "conn1" (Epoch 4 "c")
    bounds "check 1" "conn1" (Epoch 4 "c", Epoch 4 "c")
    -- check 2: the notice of the chain of the lease: the epoch of the lease, as before
    setConnLease db "conn2" ConnLease {holds = False, epoch = Epoch 9 "b", fe = Epoch 4 "c", fs = Epoch 4 "c"}
    setLeaseNotice db 1 "conn2" (Epoch 4 "c")
    bounds "check 2" "conn2" (Epoch 9 "b", Epoch 4 "c")
    -- check 3: the notice of an older chain changes nothing
    setConnLease db "conn3" ConnLease {holds = False, epoch = Epoch 9 "b", fe = Epoch 5 "d", fs = Epoch 5 "d"}
    setLeaseNotice db 1 "conn3" (Epoch 4 "c")
    bounds "check 3" "conn3" (Epoch 9 "b", Epoch 5 "d")
    -- check 4: no lease (the device never had the connection): the notice alone, as before
    setLeaseNotice db 1 "conn4" (Epoch 4 "c")
    bounds "check 4" "conn4" (Epoch 4 "c", Epoch 4 "c")
  closeDBStore st

-- E9vf1 (E8, F30): the epoch of a device can go down to the start of a newer chain, so one device can make two grants
-- with the same epoch in different chains. Their parts are kept by the chain too: a part of the older grant that comes
-- late (sent again) does not replace or complete the newer one.
testGrantPartsChain :: DBOpts -> IO ()
testGrantPartsChain opts = do
  Right st <- createStore opts $ cfg MCError
  withTransaction st $ \db -> do
    let e = Epoch 4 "d1"
        feOld = noEpoch
        feNew = Epoch 2 "d2"
        parts :: String -> Epoch -> [(Int, ByteString)] -> IO ()
        parts check fe expected = ((check,) <$> getGrantParts db "dev1" "conn1" fe e) `shouldReturn` (check, expected)
    -- the newer grant (two parts) has its first part, and then the first part of the older one comes again
    saveGrantPart db "dev1" "conn1" feNew e 0 "new 0"
    saveGrantPart db "dev1" "conn1" feOld e 0 "old 0"
    saveGrantPart db "dev1" "conn1" feOld e 1 "old 1"
    -- check 1: the newer grant has its own first part only
    parts "check 1" feNew [(0, "new 0")]
    -- check 2: the older grant has its parts
    parts "check 2" feOld [(0, "old 0"), (1, "old 1")]
    saveGrantPart db "dev1" "conn1" feNew e 1 "new 1"
    -- check 3: the newer grant is complete with its own parts
    parts "check 3" feNew [(0, "new 0"), (1, "new 1")]
    -- check 4: deleting the parts of the connection from the device deletes both
    deleteGrantParts db "dev1" "conn1"
    parts "check 4" feNew []
    parts "check 4" feOld []
  closeDBStore st

-- E9g2: an agent that starts reads from the store whether the parts of a grant wait in the delivery queue (they
-- are not put there again), were sent (the grant is done) or are gone (they are put there again).
testLeaseGrantState :: DBOpts -> IO ()
testLeaseGrantState opts = do
  Right st <- createStore opts $ cfg MCError
  withTransaction st $ \db -> do
    DB.execute_ db "INSERT INTO users (user_id) VALUES (1)"
    DB.execute_ db "INSERT INTO connections (user_id, conn_id, conn_mode, smp_agent_version, duplex_handshake) VALUES (1, CAST('dev1' AS BLOB), 'INV', 1, 1)"
    getLeaseGrantState db "conn1" e1 `shouldReturn` LGGone
    createLeaseGrant db $ grant e1
    -- the parts were not put into the queue
    getLeaseGrantState db "conn1" e1 `shouldReturn` LGUnsent
    getLeaseGrantState db "conn1" e2 `shouldReturn` LGGone
    -- the parts are in the queue: the message with the last part has a delivery
    DB.execute_ db "INSERT INTO messages (conn_id, internal_id, internal_ts, msg_type) VALUES (CAST('dev1' AS BLOB), 5, '2026-12-25 00:00:00', CAST('M' AS BLOB))"
    DB.execute_ db "INSERT INTO snd_message_deliveries (conn_id, snd_queue_id, internal_id) VALUES (CAST('dev1' AS BLOB), 1, 5)"
    setLeaseGrantMsg db "conn1" e1 5
    getLeaseGrantState db "conn1" e1 `shouldReturn` LGQueued 5
    -- a delivery that failed is not tried again
    DB.execute_ db "UPDATE snd_message_deliveries SET failed = 1"
    getLeaseGrantState db "conn1" e1 `shouldReturn` LGUnsent
    DB.execute_ db "UPDATE snd_message_deliveries SET failed = 0"
    getLeaseGrantState db "conn1" e1 `shouldReturn` LGQueued 5
    -- sent: the delivery is deleted, the message stays for its receipt
    DB.execute_ db "DELETE FROM snd_message_deliveries"
    getLeaseGrantState db "conn1" e1 `shouldReturn` LGSent
    -- another message that was sent to the device, and the same message of another device
    deleteLeaseGrantSent db "dev1" 4
    deleteLeaseGrantSent db "dev2" 5
    getLeaseGrantState db "conn1" e1 `shouldReturn` LGSent
    -- the message expired while the queue of the device was full: it is deleted, the parts are sent again
    DB.execute_ db "DELETE FROM messages"
    getLeaseGrantState db "conn1" e1 `shouldReturn` LGUnsent
    -- the next grant of the connection replaces this one, and its parts were not put into the queue
    createLeaseGrant db $ grant e2
    getLeaseGrantState db "conn1" e1 `shouldReturn` LGGone
    getLeaseGrantState db "conn1" e2 `shouldReturn` LGUnsent
    -- the message with the last part was sent: the grant is deleted
    setLeaseGrantMsg db "conn1" e2 6
    deleteLeaseGrantSent db "dev1" 6
    getLeaseGrantState db "conn1" e2 `shouldReturn` LGGone
    (length <$> getLeaseGrants db "dev1") `shouldReturn` 0
  closeDBStore st
  where
    e1 = Epoch 1 "device1"
    e2 = Epoch 2 "device1"
    grant e = LeaseGrant {connId = "conn1", toConnId = "dev1", epoch = e, fe = noEpoch, snapshot = "snapshot"}

-- E9q3: the requests of this device to another device since a message of that device came, and the probes past the
-- limit, are kept over a restart of the agent (the back-off, the limit and the probes continue). A message of the
-- device deletes them, and so does the deletion of the device connection.
testLeaseRequestCounts :: DBOpts -> IO ()
testLeaseRequestCounts opts = do
  Right st <- createStore opts $ cfg MCError
  let t1 = UTCTime (fromGregorian 2027 1 16) 36000
      t2 = UTCTime (fromGregorian 2027 1 16) 36030
      sentRows :: String -> [(ByteString, ByteString, UTCTime, Int)] -> IO ()
      sentRows check expected = withTransaction st $ \db -> ((check,) . sortOn (\(d, k, _, _) -> (d, k)) <$> getLeaseRequestsSent db) `shouldReturn` (check, expected)
      probeRows :: String -> [(ByteString, Int)] -> IO ()
      probeRows check expected = withTransaction st $ \db -> ((check,) . sortOn fst <$> getLeaseRequestProbes db) `shouldReturn` (check, expected)
  withTransaction st $ \db -> do
    DB.execute_ db "INSERT INTO users (user_id) VALUES (1)"
    DB.execute_ db "INSERT INTO connections (user_id, conn_id, conn_mode, smp_agent_version, duplex_handshake) VALUES (1, CAST('dev1' AS BLOB), 'INV', 1, 1)"
    DB.execute_ db "INSERT INTO connections (user_id, conn_id, conn_mode, smp_agent_version, duplex_handshake) VALUES (1, CAST('dev2' AS BLOB), 'INV', 1, 1)"
    setLeaseRequestSent db "dev1" "conn1" t1 1
    setLeaseRequestSent db "dev1" "conn2" t1 1
    setLeaseRequestSent db "dev2" "conn1" t1 1
    -- the next request for the same connection replaces the time and the number
    setLeaseRequestSent db "dev1" "conn1" t2 2
    setLeaseRequestProbes db "dev1" 1
    setLeaseRequestProbes db "dev1" 2
    setLeaseRequestProbes db "dev2" 1
  -- check 1: read back as written, one row for each device and connection
  sentRows "check 1" [("dev1", "conn1", t2, 2), ("dev1", "conn2", t1, 1), ("dev2", "conn1", t1, 1)]
  -- check 2: one probe count for each device, the last one written
  probeRows "check 2" [("dev1", 2), ("dev2", 1)]
  -- check 3: kept when the store is opened again (a restart of the agent)
  closeDBStore st
  Right st' <- createStore opts $ cfg MCError
  withTransaction st' $ \db -> do
    rows <- sortOn (\(d, k, _, _) -> (d, k)) <$> getLeaseRequestsSent db
    labelled "check 3" rows [("dev1", "conn1", t2, 2), ("dev1", "conn2", t1, 1), ("dev2", "conn1", t1, 1)]
    -- check 4: a message of the first device deletes its rows only
    deleteLeaseRequests db "dev1"
    rows4 <- getLeaseRequestsSent db
    probes4 <- getLeaseRequestProbes db
    labelled "check 4" (rows4, probes4) ([("dev2", "conn1", t1, 1)], [("dev2", 1)])
    -- check 5: the connection of the second device is deleted: its rows go too
    DB.execute_ db "DELETE FROM connections WHERE conn_id = CAST('dev2' AS BLOB)"
    deleteOrphanConnLeases db
    rows5 <- getLeaseRequestsSent db
    probes5 <- getLeaseRequestProbes db
    labelled "check 5" (rows5, probes5) ([], [])
  closeDBStore st'
  where
    labelled :: (Eq a, Show a) => String -> a -> a -> IO ()
    labelled check actual expected = (check, actual) `shouldBe` (check, expected)

-- | E9vf3b, R-REPORT (E8, task 322): the dirty mark of a connection is in its lease row. Marking a connection without a
-- row makes a held row; writing the lease (a grant, a notice, a takeover) keeps the mark; it is kept when the store is
-- opened again (a restart of the agent), and cleared when the report is sent.
testSendDirty :: DBOpts -> IO ()
testSendDirty opts = do
  Right st <- createStore opts $ cfg MCError
  withTransaction st $ \db -> do
    -- check 1: a connection without a row is not dirty; marking it makes a held row
    getConnSendDirty db "conn1" >>= expect "check 1: not dirty" False
    setConnSendDirty db "conn1" True
    getConnSendDirty db "conn1" >>= expect "check 1: dirty" True
    getConnHolds db "conn1" >>= expect "check 1: held" True
    -- check 2: the lease is written (the connection is given away): the mark stays
    lease <- getConnLease db "conn1"
    setConnLease db "conn1" (lease {holds = False, epoch = Epoch 3 "dev"} :: ConnLease)
    getConnSendDirty db "conn1" >>= expect "check 2: dirty after setConnLease" True
    setConnHolds db "conn1" True
    getConnSendDirty db "conn1" >>= expect "check 2: dirty after setConnHolds" True
    -- check 3: marking a connection with a row keeps its lease; another connection is not marked
    setConnHolds db "conn2" False
    setConnSendDirty db "conn2" True
    getConnHolds db "conn2" >>= expect "check 3: not held" False
    getConnSendDirty db "conn3" >>= expect "check 3: another connection" False
  -- check 4: kept when the store is opened again
  closeDBStore st
  Right st' <- createStore opts $ cfg MCError
  withTransaction st' $ \db -> do
    getConnSendDirty db "conn1" >>= expect "check 4: dirty after a restart" True
    -- check 5: cleared, and the lease is kept
    setConnSendDirty db "conn1" False
    getConnSendDirty db "conn1" >>= expect "check 5: cleared" False
    getConnSendDirty db "conn2" >>= expect "check 5: the other mark stays" True
    ConnLease {holds, epoch} <- getConnLease db "conn1"
    expect "check 5: the lease is kept" (True, Epoch 3 "dev") (holds, epoch)
    -- check 6: a kept report (report_pending) is apart from the mark, and kept by setConnLease
    getConnReportPending db "conn1" >>= expect "check 6: no report kept" False
    setConnReportPending db "conn1" True
    lease' <- getConnLease db "conn1"
    setConnLease db "conn1" lease'
    getConnReportPending db "conn1" >>= expect "check 6: kept" True
    getConnSendDirty db "conn1" >>= expect "check 6: the mark is apart" False
    setConnReportPending db "conn1" False
    getConnReportPending db "conn1" >>= expect "check 6: cleared" False
  closeDBStore st'
  where
    expect :: (Eq a, Show a) => String -> a -> a -> IO ()
    expect check expected actual = (check, actual) `shouldBe` (check, expected)

testOrphans :: DBOpts -> IO ()
testOrphans opts = do
  Right st <- createStore opts $ cfg MCError
  withTransaction st $ \db -> do
    DB.execute_ db "INSERT INTO users (user_id) VALUES (1)"
    DB.execute_ db "INSERT INTO connections (user_id, conn_id, conn_mode, smp_agent_version, duplex_handshake) VALUES (1, CAST('conn1' AS BLOB), 'INV', 1, 1)"
    setConnHolds db "conn1" False
    setConnHolds db "conn2" False
    deleteOrphanConnLeases db
    getConnHolds db "conn1" `shouldReturn` False
    getConnHolds db "conn2" `shouldReturn` True
    setDeviceConn db "conn1" 1
    setDeviceConn db "conn2" 1
    deleteOrphanConnLeases db
    getDeviceConn db "conn1" `shouldReturn` Just 1
    getDeviceConn db "conn2" `shouldReturn` Nothing
  closeDBStore st
