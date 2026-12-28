{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE NamedFieldPuns #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}

module AgentTests.LeaseStoreTests (leaseStoreTests) where

import Control.Exception (IOException, catch, finally)
import Control.Monad
import Data.Text (Text)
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
    it "should say where the parts of a grant are from the store" testLeaseGrantState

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
leaseTables = ["conn_leases", "device_conns", "lease_device", "lease_grant_parts", "lease_grants", "lease_log", "lease_migrations", "lease_notices", "lease_snd_taken", "lease_user_devices", "lease_users_left"]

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
