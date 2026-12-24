{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE NamedFieldPuns #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | Snapshot of one agent connection: every database row that belongs to it,
-- so that the connection can be moved to another database (another device of the same user).
--
-- The snapshot is generic over the schema: rows are read and written by column name,
-- and import refuses a snapshot whose columns differ from the local tables.
-- Both databases must therefore be at the same migration.
module Simplex.Messaging.Agent.Store.SQLite.Snapshot
  ( ConnSnapshot (..),
    SnapTable (..),
    SnapValue (..),
    TableSpec (..),
    snapshotVersion,
    snapshotTables,
    notMovedTables,
    exportConnSnapshot,
    importConnSnapshot,
    dropConnRatchet,
    tableColumns,
  )
where

import Control.Monad
import Control.Monad.Except
import Control.Monad.IO.Class
import Control.Monad.Trans.Except
import qualified Data.Attoparsec.ByteString.Char8 as A
import Data.ByteString.Char8 (ByteString)
import qualified Data.ByteString.Char8 as B
import Data.Int (Int64)
import Data.List (elemIndex, sort, (\\))
import qualified Data.Map.Strict as M
import qualified Data.Set as S
import Data.Text (Text)
import qualified Data.Text as T
import Data.Text.Encoding (decodeUtf8', encodeUtf8)
import Data.Time.Clock (UTCTime)
import Data.Time.Clock.System (SystemTime (..), systemToUTCTime, utcToSystemTime)
import Data.Word (Word16)
import Database.SQLite.Simple (Only (..), Query (..), SQLData (..))
import Simplex.Messaging.Agent.Protocol (AgentMessageType (..), ConnId, UserId)
import Simplex.Messaging.Agent.Store (StoreError (..))
import Simplex.Messaging.Agent.Store.AgentStore ()
import qualified Simplex.Messaging.Agent.Store.SQLite.DB as DB
import Simplex.Messaging.Encoding
import Text.Read (readMaybe)

-- Version 2 adds sndDelivered and rcvHashes. A snapshot with neither is made as version 1, that the devices with the
-- earlier code accept; they refuse version 2 (it does not parse for them: the grant is rejected). A connection that
-- received a message in the last 21 days has hashes, so nearly every snapshot is version 2: the devices of a user
-- are updated together (Kacper, 2026-12-23, Vikunja #212).
snapshotVersion :: Word16
snapshotVersion = 2

-- | A table whose rows belong to a connection.
data TableSpec = TableSpec
  { tsTable :: Text,
    -- | the column that holds the connection ID
    tsConnCol :: Text,
    -- | row IDs assigned by the database, not moved
    tsDropCols :: [Text]
  }

-- | Tables moved with a connection, in insertion order.
snapshotTables :: [TableSpec]
snapshotTables =
  [ TableSpec "connections" "conn_id" [],
    TableSpec "rcv_queues" "conn_id" [],
    TableSpec "snd_queues" "conn_id" [],
    TableSpec "ratchets" "conn_id" [],
    TableSpec "skipped_messages" "conn_id" ["skipped_message_id"],
    TableSpec "messages" "conn_id" [],
    TableSpec "rcv_messages" "conn_id" [],
    TableSpec "snd_messages" "conn_id" [],
    TableSpec "snd_message_deliveries" "conn_id" ["snd_message_delivery_id"],
    TableSpec "conn_confirmations" "conn_id" [],
    TableSpec "conn_invitations" "contact_conn_id" [],
    TableSpec "commands" "conn_id" ["command_id"],
    TableSpec "encrypted_rcv_message_hashes" "conn_id" ["encrypted_rcv_message_hash_id"],
    TableSpec "processed_ratchet_key_hashes" "conn_id" ["processed_ratchet_key_hash_id"],
    TableSpec "address_ratchet_keys" "conn_id" ["address_ratchet_key_id"]
  ]

-- | Tables with a connection ID that are deliberately not moved.
notMovedTables :: [Text]
notMovedTables =
  [ "ntf_subscriptions", -- the notification subscription stays with the device that holds the token
    "conn_leases", -- whether this device holds the connection: each device has its own answer
    "device_conns", -- connections to the other devices are not given away
    "lease_grants", -- a grant made holds the snapshot itself
    "lease_grant_parts",
    "lease_log" -- what happened on this device
  ]

newtype SnapValue = SnapValue SQLData
  deriving (Eq, Show)

data SnapTable = SnapTable
  { table :: Text,
    columns :: [Text],
    rows :: [[SnapValue]]
  }
  deriving (Eq, Show)

data ConnSnapshot = ConnSnapshot
  { version :: Word16,
    connId :: ConnId,
    -- | (host, port, key_hash) of the servers that the queues and commands refer to
    servers :: [[SnapValue]],
    -- | (snd_message_body_id, agent_msg) referred to by snd_messages; IDs are re-assigned on import
    sndBodies :: [(Int64, ByteString)],
    tables :: [SnapTable],
    -- | (internal_id, internal_snd_id, internal_ts, internal_hash) of the messages that were delivered and wait for
    -- their receipts: they are not in the tables. The other columns of their rows are read only to send a message.
    sndDelivered :: [(Int64, Int64, UTCTime, ByteString)],
    -- | (created_at in seconds, hash) of the received messages (encrypted_rcv_message_hashes): they are not in the
    -- tables. The hash is read to know a message that the router delivers again, the time to delete the row.
    rcvHashes :: [(Int64, ByteString)]
  }
  deriving (Eq, Show)

instance Encoding SnapValue where
  smpEncode (SnapValue v) = case v of
    SQLNull -> "N"
    SQLInteger i -> "I" <> smpEncode i
    SQLFloat d -> "F" <> smpEncode (B.pack $ show d)
    SQLText t -> "T" <> smpEncode (Large $ encodeUtf8 t)
    SQLBlob b -> "B" <> smpEncode (Large b)
  smpP =
    SnapValue <$> do
      A.anyChar >>= \case
        'N' -> pure SQLNull
        'I' -> SQLInteger <$> smpP
        'F' -> maybe (fail "bad float") (pure . SQLFloat) . readMaybe . B.unpack =<< smpP
        'T' -> either (const $ fail "bad text") (pure . SQLText) . decodeUtf8' . unLarge =<< smpP
        'B' -> SQLBlob . unLarge <$> smpP
        _ -> fail "bad SnapValue"

-- lists longer than 255 elements (smpEncodeList is limited to 255)
encodeList :: (a -> ByteString) -> [a] -> ByteString
encodeList enc xs = smpEncode (fromIntegral (length xs) :: Int64) <> B.concat (map enc xs)

listP :: A.Parser a -> A.Parser [a]
listP p = do
  n :: Int64 <- smpP
  A.count (fromIntegral n) p

textP :: A.Parser Text
textP = either (const $ fail "bad text") pure . decodeUtf8' =<< smpP

instance Encoding SnapTable where
  smpEncode SnapTable {table, columns, rows} =
    smpEncode (encodeUtf8 table)
      <> encodeList (smpEncode . encodeUtf8) columns
      <> encodeList (encodeList smpEncode) rows
  smpP = SnapTable <$> textP <*> listP textP <*> listP (listP smpP)

instance Encoding ConnSnapshot where
  smpEncode ConnSnapshot {version, connId, servers, sndBodies, tables, sndDelivered, rcvHashes} =
    smpEncode (version, connId)
      <> encodeList (encodeList smpEncode) servers
      <> encodeList (\(i, b) -> smpEncode (i, Large b)) sndBodies
      <> encodeList smpEncode tables
      <> (if version >= 2 then encodeList delivered sndDelivered <> encodeList smpEncode rcvHashes else "")
    where
      delivered (msgId, sndId, ts, hash) =
        let MkSystemTime sec ns = utcToSystemTime ts
         in smpEncode (msgId, sndId, sec, ns, hash)
  smpP = do
    (version, connId) <- smpP
    servers <- listP (listP smpP)
    sndBodies <- listP $ (\(i, Large b) -> (i, b)) <$> smpP
    tables <- listP smpP
    sndDelivered <- if version >= 2 then listP deliveredP else pure []
    rcvHashes <- if version >= 2 then listP smpP else pure []
    pure ConnSnapshot {version, connId, servers, sndBodies, tables, sndDelivered, rcvHashes}
    where
      deliveredP = (\(msgId, sndId, sec, ns, hash) -> (msgId, sndId, systemToUTCTime $ MkSystemTime sec ns, hash)) <$> smpP

q :: Text -> Query
q = Query

commaSep :: [Text] -> Text
commaSep = T.intercalate ", "

-- | Column names of a table, in declaration order.
tableColumns :: DB.Connection -> Text -> IO [Text]
tableColumns db t = map fromOnly <$> DB.query db "SELECT name FROM pragma_table_info(?) ORDER BY cid" (Only t)

specColumns :: DB.Connection -> TableSpec -> IO [Text]
specColumns db TableSpec {tsTable, tsDropCols} = (\\ tsDropCols) <$> tableColumns db tsTable

-- a value must fit the Large encoding (64 KB)
checkSize :: Text -> [SnapValue] -> Either StoreError ()
checkSize t = mapM_ $ \(SnapValue v) -> case v of
  SQLBlob b | B.length b > maxLarge -> tooLarge
  SQLText s | B.length (encodeUtf8 s) > maxLarge -> tooLarge
  _ -> Right ()
  where
    maxLarge = 65535
    tooLarge = Left $ SEInternal $ "snapshot: value too large in " <> encodeUtf8 t

-- The rows of encrypted_rcv_message_hashes that are moved as (created_at in seconds, hash): the time is the text
-- that SQLite wrote (the default of the column, datetime('now')), so that the import writes the same text again,
-- and the hash fits one byte of length. Any other row is moved as a row of the table.
compactRcvHash :: Text
compactRcvHash = "typeof(hash) = 'blob' AND length(hash) < 256 AND created_at = datetime(CAST(strftime('%s', created_at) AS INTEGER), 'unixepoch')"

-- | Reads every row of the connection. Must run in one transaction.
exportConnSnapshot :: DB.Connection -> ConnId -> IO (Either StoreError ConnSnapshot)
exportConnSnapshot db connId = runExceptT $ do
  exists :: [Only Int64] <- liftIO $ DB.query db "SELECT 1 FROM connections WHERE conn_id = ?" (Only $ SQLBlob connId)
  when (null exists) $ throwE SEConnNotFound
  -- A message that was sent stays until its receipt comes, or for 21 days, with the key that it was encrypted with
  -- (about 2.5 kB with the post-quantum header). The key is read only to send the message: without a delivery
  -- that waits it is not needed, and it was most of a snapshot (1.8 MB for 730 messages that were sent; a router
  -- keeps 128 messages of a queue, a part of a grant is 12 kB).
  liftIO $
    DB.execute
      db
      "UPDATE snd_messages SET msg_encrypt_key = NULL, padded_msg_len = NULL \
      \WHERE conn_id = ? AND msg_encrypt_key IS NOT NULL \
      \AND NOT EXISTS (SELECT 1 FROM snd_message_deliveries d WHERE d.conn_id = snd_messages.conn_id AND d.internal_id = snd_messages.internal_id)"
      (Only $ SQLBlob connId)
  -- A message that was delivered stays until its receipt comes, or for 21 days, without its body: two rows of about
  -- 220 bytes, and a conversation has thousands of them when the contact sends no receipts. A receipt and the expiration
  -- read four of their values (getSndMsgViaRcpt, deleteSndMsgsExpired): only these are moved (61 bytes).
  sndDelivered :: [(Int64, Int64, UTCTime, ByteString)] <-
    liftIO $
      DB.query
        db
        "SELECT m.internal_id, s.internal_snd_id, m.internal_ts, s.internal_hash \
        \FROM snd_messages s \
        \JOIN messages m ON m.conn_id = s.conn_id AND m.internal_id = s.internal_id \
        \WHERE s.conn_id = ? AND m.msg_type = ? AND m.internal_snd_id = s.internal_snd_id AND m.internal_rcv_id IS NULL \
        \AND length(m.msg_body) = 0 AND length(s.internal_hash) < 256 \
        \AND s.rcpt_internal_id IS NULL AND s.rcpt_status IS NULL \
        \AND s.msg_encrypt_key IS NULL AND s.padded_msg_len IS NULL AND s.snd_message_body_id IS NULL \
        \AND NOT EXISTS (SELECT 1 FROM snd_message_deliveries d WHERE d.conn_id = s.conn_id AND d.internal_id = s.internal_id) \
        \ORDER BY m.internal_id"
        (SQLBlob connId, AM_A_MSG_)
  let deliveredIds = S.fromList $ map (\(msgId, _, _, _) -> msgId) sndDelivered
      notDelivered t columns
        | t `elem` ["messages", "snd_messages"], Just i <- elemIndex "internal_id" columns =
            filter $ \row -> case drop i row of
              SQLInteger msgId : _ -> msgId `S.notMember` deliveredIds
              _ -> True
        | otherwise = id
  -- A received message leaves its hash for 21 days (also a receipt): a row of 106 bytes, of which the hash and the
  -- time it was written are read (checkRcvMsgHashExists, deleteRcvMsgHashesExpired): only these are moved (41 bytes).
  rcvHashes :: [(Int64, ByteString)] <-
    liftIO $
      DB.query
        db
        (q $ "SELECT CAST(strftime('%s', created_at) AS INTEGER), hash FROM encrypted_rcv_message_hashes WHERE conn_id = ? AND " <> compactRcvHash <> " ORDER BY encrypted_rcv_message_hash_id")
        (Only $ SQLBlob connId)
  tables <- forM snapshotTables $ \ts@TableSpec {tsTable, tsConnCol, tsDropCols} -> do
    columns <- liftIO $ specColumns db ts
    -- rows keep the order of their database-assigned IDs (deliveries and commands are processed in this order);
    -- tables without such IDs are ordered by all columns, to make the snapshot deterministic
    let order
          | null tsDropCols = commaSep $ map (T.pack . show) [1 .. length columns]
          | otherwise = commaSep tsDropCols
        -- the rows that are not moved in the short form (also when the condition is NULL)
        notCompact
          | tsTable == "encrypted_rcv_message_hashes" = " AND (" <> compactRcvHash <> ") IS NOT 1"
          | otherwise = ""
    rs :: [[SQLData]] <-
      liftIO $ DB.query db (q $ "SELECT " <> commaSep columns <> " FROM " <> tsTable <> " WHERE " <> tsConnCol <> " = ?" <> notCompact <> " ORDER BY " <> order) (Only $ SQLBlob connId)
    let rows = map (map SnapValue) $ notDelivered tsTable columns rs
    except $ mapM_ (checkSize tsTable) rows
    pure SnapTable {table = tsTable, columns, rows}
  srvs :: [[SQLData]] <-
    liftIO $
      DB.query
        db
        "SELECT host, port, key_hash FROM servers WHERE (host, port) IN (\
        \  SELECT host, port FROM rcv_queues WHERE conn_id = ?\
        \  UNION SELECT host, port FROM snd_queues WHERE conn_id = ?\
        \  UNION SELECT host, port FROM commands WHERE conn_id = ? AND host IS NOT NULL\
        \) ORDER BY host, port"
        (SQLBlob connId, SQLBlob connId, SQLBlob connId)
  sndBodies :: [(Int64, ByteString)] <-
    liftIO $
      DB.query
        db
        "SELECT snd_message_body_id, agent_msg FROM snd_message_bodies WHERE snd_message_body_id IN (\
        \  SELECT snd_message_body_id FROM snd_messages WHERE conn_id = ?\
        \) ORDER BY snd_message_body_id"
        (Only $ SQLBlob connId)
  forM_ sndBodies $ \(_, b) -> except $ checkSize "snd_message_bodies" [SnapValue $ SQLBlob b]
  let version = if null sndDelivered && null rcvHashes then 1 else snapshotVersion
  pure ConnSnapshot {version, connId, servers = map (map SnapValue) srvs, sndBodies, tables, sndDelivered, rcvHashes}

-- | Replaces the connection with the snapshot, as a connection of the given user. Must run in one transaction.
importConnSnapshot :: DB.Connection -> UserId -> ConnSnapshot -> IO (Either StoreError ())
importConnSnapshot db userId ConnSnapshot {version, connId, servers, sndBodies, tables, sndDelivered, rcvHashes} = runExceptT $ do
  unless (version == 1 || version == snapshotVersion) $ throwE $ SEInternal "snapshot: unsupported version"
  unless (map table tables == map tsTable snapshotTables) $ throwE $ SEInternal "snapshot: different tables"
  forM_ (zip snapshotTables tables) $ \(ts, SnapTable {table, columns, rows}) -> do
    cols <- liftIO $ specColumns db ts
    unless (sort cols == sort columns) $ throwE $ SEInternal $ "snapshot: different columns in " <> encodeUtf8 table
    unless (all ((== length columns) . length) rows) $ throwE $ SEInternal $ "snapshot: bad row in " <> encodeUtf8 table
  liftIO $ do
    -- foreign keys between the tables of one connection are checked at commit
    DB.execute_ db "PRAGMA defer_foreign_keys = ON"
    deleteConnRows
    forM_ servers $ \srv ->
      DB.execute db "INSERT INTO servers (host, port, key_hash) VALUES (?,?,?) ON CONFLICT (host, port) DO NOTHING" (map unSnap srv)
    bodyIds <- fmap M.fromList . forM sndBodies $ \(oldId, body) -> do
      DB.execute db "INSERT INTO snd_message_bodies (agent_msg) VALUES (?)" (Only $ SQLBlob body)
      [Only newId] <- DB.query_ db "SELECT last_insert_rowid()"
      pure (oldId, newId :: Int64)
    forM_ tables $ \SnapTable {table, columns, rows} ->
      forM_ rows $ \row ->
        DB.execute
          db
          (q $ "INSERT INTO " <> table <> " (" <> commaSep columns <> ") VALUES (" <> commaSep (map (const "?") columns) <> ")")
          (fixRow bodyIds table columns $ map unSnap row)
    forM_ sndDelivered $ \(msgId, sndId, ts, hash) -> do
      DB.execute
        db
        "INSERT INTO messages (conn_id, internal_id, internal_ts, internal_snd_id, msg_type) VALUES (?,?,?,?,?)"
        (SQLBlob connId, msgId, ts, sndId, AM_A_MSG_)
      DB.execute
        db
        "INSERT INTO snd_messages (conn_id, internal_snd_id, internal_id, internal_hash) VALUES (?,?,?,?)"
        (SQLBlob connId, sndId, msgId, SQLBlob hash)
    -- updated_at has no reader: it gets the time of created_at
    forM_ rcvHashes $ \(ts, hash) ->
      DB.execute
        db
        "INSERT INTO encrypted_rcv_message_hashes (conn_id, hash, created_at, updated_at) VALUES (?, ?, datetime(?, 'unixepoch'), datetime(?, 'unixepoch'))"
        (SQLBlob connId, SQLBlob hash, ts, ts)
  where
    unSnap (SnapValue v) = v
    deleteConnRows = do
      DB.execute
        db
        "DELETE FROM snd_message_bodies WHERE snd_message_body_id IN (SELECT snd_message_body_id FROM snd_messages WHERE conn_id = ?)"
        (Only $ SQLBlob connId)
      forM_ (reverse snapshotTables) $ \TableSpec {tsTable, tsConnCol} ->
        DB.execute db (q $ "DELETE FROM " <> tsTable <> " WHERE " <> tsConnCol <> " = ?") (Only $ SQLBlob connId)
    -- values that are local to a database
    fixRow :: M.Map Int64 Int64 -> Text -> [Text] -> [SQLData] -> [SQLData]
    fixRow bodyIds table columns = case table of
      "connections" -> set "user_id" (const $ SQLInteger userId)
      "rcv_queues" -> set "client_notice_id" (const SQLNull) . set "rcv_service_assoc" (const $ SQLInteger 0)
      "snd_messages" -> set "snd_message_body_id" $ \case
        SQLInteger i -> maybe SQLNull SQLInteger $ M.lookup i bodyIds
        v -> v
      _ -> id
      where
        set col f row = case elemIndex col columns of
          Just i | (before, v : after) <- splitAt i row -> before <> (f v : after)
          _ -> row

-- | Deletes the ratchet state and the skipped message keys, keeping the connection and its queues.
-- This is the state of a device that does not hold the connection.
dropConnRatchet :: DB.Connection -> ConnId -> IO ()
dropConnRatchet db connId = do
  DB.execute db "DELETE FROM skipped_messages WHERE conn_id = ?" (Only $ SQLBlob connId)
  DB.execute db "UPDATE ratchets SET ratchet_state = NULL WHERE conn_id = ?" (Only $ SQLBlob connId)
