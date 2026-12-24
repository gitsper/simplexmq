{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE NamedFieldPuns #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# OPTIONS_GHC -fno-warn-ambiguous-fields #-}

module AgentTests.SnapshotTests (snapshotTests) where

import AgentTests.EqInstances ()
import AgentTests.SQLiteTests
import Control.Exception (bracket)
import Control.Monad
import Data.ByteString.Char8 (ByteString)
import qualified Data.ByteString.Char8 as B
import Data.Int (Int64)
import Data.List (elemIndex)
import Data.Text (Text)
import Data.Time.Clock (UTCTime)
import Database.SQLite.Simple (Only (..), SQLData (..))
import Simplex.Messaging.Agent.Protocol
import Simplex.Messaging.Agent.Store
import Simplex.Messaging.Agent.Store.AgentStore
import Simplex.Messaging.Agent.Store.SQLite.Common (DBStore)
import qualified Simplex.Messaging.Agent.Store.SQLite.DB as DB
import qualified Simplex.Messaging.Crypto as C
import Simplex.Messaging.Agent.Store.SQLite.Snapshot
import Simplex.Messaging.Encoding (Encoding (..))
import Test.Hspec hiding (fit, it)
import Util

snapshotTests :: Spec
snapshotTests = do
  it "should cover every table that refers to a connection" testTablesCovered
  it "should move a connection to another database" testExportImport
  it "should move the messages that wait for receipts without the values that only sending reads" testDeliveredMsgs
  it "should move the hashes of the received messages as the hash and the time" testRcvHashes
  it "should refuse a snapshot with different columns" testColumnsMismatch
  it "should drop the ratchet and keep the connection" testDropRatchet

withStores :: (DBStore -> DBStore -> IO a) -> IO a
withStores f = bracket createStore' removeStore $ \a -> bracket createStore' removeStore $ f a

-- every table that has a connection ID column, or a foreign key to connections, is either moved or listed as not moved
testTablesCovered :: IO ()
testTablesCovered = bracket createStore' removeStore $ \st -> withTransaction st $ \db -> do
  tbls :: [Only Text] <- DB.query_ db "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'"
  connTables <- flip filterM (map fromOnly tbls) $ \t -> do
    cols <- tableColumns db t
    fks :: [Only Text] <- DB.query db "SELECT \"table\" FROM pragma_foreign_key_list(?)" (Only t)
    pure $ t /= "connections" && (any (`elem` cols) ["conn_id", "contact_conn_id"] || Only "connections" `elem` fks)
  let known = map tsTable snapshotTables <> notMovedTables
  filter (`notElem` known) connTables `shouldBe` []

populate :: DBStore -> IO ()
populate st = withTransaction st $ \db -> do
  g <- C.newRandom
  Right (connId, rq) <- createRcvConn db g cData1 rcvQueue1 SCMInvitation
  Right sq <- upgradeRcvConnToDuplex db connId sndQueue1
  testCreateRcvMsg_ db 0 "" connId rq $ mkRcvMsgData (InternalId 1) (InternalRcvId 1) 1 "1" "rcv_hash_1"
  testCreateSndMsg_ db "" connId sq $ mkSndMsgData (InternalId 2) (InternalSndId 1) "snd_hash_1"
  DB.execute db "INSERT INTO ratchets (conn_id, ratchet_state, e2e_version) VALUES (?, ?, 3)" (connId, SQLBlob "ratchet state")
  DB.execute db "INSERT INTO skipped_messages (conn_id, header_key, msg_n, msg_key) VALUES (?, ?, 7, ?)" (connId, SQLBlob "hk", SQLBlob "mk")
  DB.execute db "INSERT INTO encrypted_rcv_message_hashes (conn_id, hash) VALUES (?, ?)" (connId, SQLBlob "hash1")
  DB.execute db "INSERT INTO processed_ratchet_key_hashes (conn_id, hash) VALUES (?, ?)" (connId, SQLBlob "hash2")
  DB.execute db "INSERT INTO snd_message_bodies (snd_message_body_id, agent_msg) VALUES (5, ?)" (Only $ SQLBlob "the body")
  DB.execute db "UPDATE snd_messages SET snd_message_body_id = 5 WHERE conn_id = ?" (Only connId)
  DB.execute db "INSERT INTO snd_message_deliveries (conn_id, snd_queue_id, internal_id) VALUES (?, 1, 2)" (Only connId)
  DB.execute db "INSERT INTO commands (conn_id, host, port, corr_id, command_tag, command) VALUES (?, 'smp.simplex.im', '5223', ?, ?, ?)" (connId, SQLBlob "1", SQLBlob "TAG", SQLBlob "cmd")

-- the snapshot without the IDs that are local to a database
normalized :: ConnSnapshot -> ([ByteString], [SnapTable], [(Int64, Int64, UTCTime, ByteString)], [(Int64, ByteString)])
normalized ConnSnapshot {sndBodies, tables, sndDelivered, rcvHashes} = (map snd sndBodies, map blank tables, sndDelivered, rcvHashes)
  where
    blank t@SnapTable {table, columns, rows}
      | table == "snd_messages", Just i <- elemIndex "snd_message_body_id" columns =
          t {rows = map (\r -> take i r <> [SnapValue SQLNull] <> drop (i + 1) r) rows}
      | otherwise = t

testExportImport :: IO ()
testExportImport = withStores $ \a b -> do
  populate a
  let connId = "conn1"
  Right s <- withTransaction a (`exportConnSnapshot` connId)
  -- every moved table but the handshake and address ones has a row in this test; the hashes of the received
  -- messages are in the short form (the message and the row that populate adds)
  let empty = [table | SnapTable {table, rows} <- tables s, null rows]
  empty `shouldBe` ["conn_confirmations", "conn_invitations", "encrypted_rcv_message_hashes", "address_ratchet_keys"]
  length (rcvHashes s) `shouldBe` 2
  smpDecode (smpEncode s) `shouldBe` Right s
  -- a message body with another ID in the importing database
  withTransaction b $ \db -> DB.execute db "INSERT INTO snd_message_bodies (snd_message_body_id, agent_msg) VALUES (5, ?)" (Only $ SQLBlob "other")
  Right () <- withTransaction b $ \db -> importConnSnapshot db 1 s
  Right s' <- withTransaction b (`exportConnSnapshot` connId)
  normalized s' `shouldBe` normalized s
  servers s' `shouldBe` servers s
  -- the typed reads return the same connection
  conn <- withTransaction a (`getConn` connId)
  conn' <- withTransaction b (`getConn` connId)
  conn' `shouldBe` conn
  bodies :: [Only ByteString] <-
    withTransaction b $ \db ->
      DB.query db "SELECT b.agent_msg FROM snd_messages m JOIN snd_message_bodies b ON b.snd_message_body_id = m.snd_message_body_id WHERE m.conn_id = ?" (Only connId)
  bodies `shouldBe` [Only "the body"]
  -- importing again replaces the connection
  Right () <- withTransaction b $ \db -> importConnSnapshot db 1 s
  Right s'' <- withTransaction b (`exportConnSnapshot` connId)
  normalized s'' `shouldBe` normalized s
  [Only (n :: Int)] <- withTransaction b (`DB.query_` "SELECT count(*) FROM snd_message_bodies")
  n `shouldBe` 2
  withTransaction b (`exportConnSnapshot` "no such connection") `shouldReturn` Left SEConnNotFound

-- A message that was delivered and has no receipt is moved in the short form (version 2), and the importing database
-- has the same values in the columns that a receipt and the expiration read.
testDeliveredMsgs :: IO ()
testDeliveredMsgs = withStores $ \a b -> do
  populate a
  let connId = "conn1" :: ConnId
  -- without a message in a short form the snapshot is version 1
  withTransaction a $ \db -> DB.execute db "DELETE FROM encrypted_rcv_message_hashes WHERE conn_id = ?" (Only connId)
  Right ConnSnapshot {version = v1, sndDelivered = ds1} <- withTransaction a (`exportConnSnapshot` connId)
  (v1, length ds1) `shouldBe` (1, 0)
  -- as deleteSndMsgDelivery leaves a message that waits for its receipt
  withTransaction a $ \db -> do
    DB.execute db "DELETE FROM snd_message_deliveries WHERE conn_id = ?" (Only connId)
    DB.execute db "UPDATE messages SET msg_body = x'' WHERE conn_id = ? AND internal_id = 2" (Only connId)
    DB.execute db "UPDATE snd_messages SET snd_message_body_id = NULL WHERE conn_id = ?" (Only connId)
  rows <- withTransaction a (`sndRows` connId)
  length rows `shouldBe` 1
  Right s@ConnSnapshot {version = v2, sndDelivered = ds2, tables = ts} <- withTransaction a (`exportConnSnapshot` connId)
  (v2, [(msgId, sndId, hash) | (msgId, sndId, _, hash) <- ds2]) `shouldBe` (2, [(2, 1, "snd_hash_1")])
  [(table, length rs) | SnapTable {table, rows = rs} <- ts, table `elem` ["messages", "snd_messages"]] `shouldBe` [("messages", 1), ("snd_messages", 0)]
  smpDecode (smpEncode s) `shouldBe` Right s
  Right () <- withTransaction b $ \db -> importConnSnapshot db 1 s
  withTransaction b (`sndRows` connId) `shouldReturn` rows
  Right s' <- withTransaction b (`exportConnSnapshot` connId)
  normalized s' `shouldBe` normalized s
  where
    sndRows :: DB.Connection -> ConnId -> IO [[SQLData]]
    sndRows db connId =
      DB.query
        db
        "SELECT m.internal_id, m.internal_ts, m.internal_rcv_id, m.internal_snd_id, m.msg_type, m.msg_body, s.internal_snd_id, s.internal_id, s.internal_hash, s.rcpt_internal_id, s.rcpt_status, s.msg_encrypt_key, s.padded_msg_len, s.snd_message_body_id FROM snd_messages s JOIN messages m ON m.conn_id = s.conn_id AND m.internal_id = s.internal_id WHERE s.conn_id = ? ORDER BY s.internal_snd_id"
        (Only connId)

-- The hash of a received message is moved as its time in seconds and the hash (version 2): 41 bytes for a hash of
-- 32, and the importing database has the same hashes with the same times: it knows a message that comes again
-- (checkRcvMsgHashExists) and deletes the hash at the same time (deleteRcvMsgHashesExpired).
testRcvHashes :: IO ()
testRcvHashes = withStores $ \a b -> do
  populate a
  let connId = "conn1" :: ConnId
      hashN :: Int -> ByteString
      hashN = C.sha256Hash . B.pack . show
  withTransaction a $ \db -> do
    -- written 30 days ago: it is deleted after 21 days
    DB.execute db "INSERT INTO encrypted_rcv_message_hashes (conn_id, hash, created_at) VALUES (?, ?, datetime('now', '-30 days'))" (connId, SQLBlob "old hash")
    -- a time that SQLite did not write in this form stays a row of the table
    DB.execute db "INSERT INTO encrypted_rcv_message_hashes (conn_id, hash, created_at) VALUES (?, ?, '2026-01-01T00:00:00Z')" (connId, SQLBlob "other form")
  Right s0 <- withTransaction a (`exportConnSnapshot` connId)
  withTransaction a $ \db ->
    forM_ [1 .. 100 :: Int] $ \i ->
      DB.execute db "INSERT INTO encrypted_rcv_message_hashes (conn_id, hash) VALUES (?, ?)" (connId, SQLBlob $ hashN i)
  Right s@ConnSnapshot {version = v, rcvHashes = hs, tables = ts} <- withTransaction a (`exportConnSnapshot` connId)
  v `shouldBe` 2
  -- the message and the row of populate, the old one, and the 100
  (length (rcvHashes s0), length hs) `shouldBe` (3, 103)
  [length rs | SnapTable {table, rows = rs} <- ts, table == "encrypted_rcv_message_hashes"] `shouldBe` [1]
  let grown = B.length (smpEncode s) - B.length (smpEncode s0)
  putStrLn $ "DIAG rcv hashes: the snapshot grows by " <> show grown <> " bytes for 100 received messages"
  grown `shouldBe` 100 * 41
  smpDecode (smpEncode s) `shouldBe` Right s
  hashesA <- withTransaction a (`hashRows` connId)
  length hashesA `shouldBe` 104
  Right () <- withTransaction b $ \db -> importConnSnapshot db 1 s
  withTransaction b (`hashRows` connId) `shouldReturn` hashesA
  Right s' <- withTransaction b (`exportConnSnapshot` connId)
  normalized s' `shouldBe` normalized s
  withTransaction b (\db -> mapM (checkRcvMsgHashExists db connId) [hashN 7, "old hash", "no such hash"]) `shouldReturn` [True, True, False]
  withTransaction b $ \db -> deleteRcvMsgHashesExpired db (21 * 86400) 1000
  withTransaction b (\db -> mapM (checkRcvMsgHashExists db connId) [hashN 7, "old hash"]) `shouldReturn` [True, False]
  where
    hashRows :: DB.Connection -> ConnId -> IO [[SQLData]]
    hashRows db connId = DB.query db "SELECT hash, created_at FROM encrypted_rcv_message_hashes WHERE conn_id = ? ORDER BY hash, created_at" (Only connId)

testColumnsMismatch :: IO ()
testColumnsMismatch = withStores $ \a b -> do
  populate a
  Right s <- withTransaction a (`exportConnSnapshot` "conn1")
  withTransaction b (`DB.execute_` "ALTER TABLE ratchets ADD COLUMN extra INTEGER")
  r <- withTransaction b $ \db -> importConnSnapshot db 1 s
  r `shouldBe` Left (SEInternal "snapshot: different columns in ratchets")
  withTransaction b (`getConn` "conn1") `shouldReturn` Left SEConnNotFound

testDropRatchet :: IO ()
testDropRatchet = bracket createStore' removeStore $ \st -> do
  populate st
  conn <- withTransaction st (`getConn` "conn1")
  withTransaction st (`dropConnRatchet` "conn1")
  rs :: [(Maybe ByteString, Int)] <-
    withTransaction st $ \db ->
      DB.query_ db "SELECT ratchet_state, (SELECT count(*) FROM skipped_messages) FROM ratchets"
  rs `shouldBe` [(Nothing, 0)]
  withTransaction st (`getConn` "conn1") `shouldReturn` conn
