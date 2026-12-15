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
import Data.List (elemIndex)
import Data.Text (Text)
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
normalized :: ConnSnapshot -> ([ByteString], [SnapTable])
normalized ConnSnapshot {sndBodies, tables} = (map snd sndBodies, map blank tables)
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
  -- every moved table but the handshake and address ones has a row in this test
  let empty = [table | SnapTable {table, rows} <- tables s, null rows]
  empty `shouldBe` ["conn_confirmations", "conn_invitations", "address_ratchet_keys"]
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
