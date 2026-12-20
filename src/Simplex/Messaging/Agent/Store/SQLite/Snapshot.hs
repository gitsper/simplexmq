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
import Data.Text (Text)
import qualified Data.Text as T
import Data.Text.Encoding (decodeUtf8', encodeUtf8)
import Data.Word (Word16)
import Database.SQLite.Simple (Only (..), Query (..), SQLData (..))
import Simplex.Messaging.Agent.Protocol (ConnId, UserId)
import Simplex.Messaging.Agent.Store (StoreError (..))
import qualified Simplex.Messaging.Agent.Store.SQLite.DB as DB
import Simplex.Messaging.Encoding
import Text.Read (readMaybe)

snapshotVersion :: Word16
snapshotVersion = 1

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
    tables :: [SnapTable]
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
  smpEncode ConnSnapshot {version, connId, servers, sndBodies, tables} =
    smpEncode (version, connId)
      <> encodeList (encodeList smpEncode) servers
      <> encodeList (\(i, b) -> smpEncode (i, Large b)) sndBodies
      <> encodeList smpEncode tables
  smpP = do
    (version, connId) <- smpP
    servers <- listP (listP smpP)
    sndBodies <- listP $ (\(i, Large b) -> (i, b)) <$> smpP
    tables <- listP smpP
    pure ConnSnapshot {version, connId, servers, sndBodies, tables}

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
  tables <- forM snapshotTables $ \ts@TableSpec {tsTable, tsConnCol, tsDropCols} -> do
    columns <- liftIO $ specColumns db ts
    -- rows keep the order of their database-assigned IDs (deliveries and commands are processed in this order);
    -- tables without such IDs are ordered by all columns, to make the snapshot deterministic
    let order
          | null tsDropCols = commaSep $ map (T.pack . show) [1 .. length columns]
          | otherwise = commaSep tsDropCols
    rs :: [[SQLData]] <-
      liftIO $ DB.query db (q $ "SELECT " <> commaSep columns <> " FROM " <> tsTable <> " WHERE " <> tsConnCol <> " = ? ORDER BY " <> order) (Only $ SQLBlob connId)
    let rows = map (map SnapValue) rs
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
  pure ConnSnapshot {version = snapshotVersion, connId, servers = map (map SnapValue) srvs, sndBodies, tables}

-- | Replaces the connection with the snapshot, as a connection of the given user. Must run in one transaction.
importConnSnapshot :: DB.Connection -> UserId -> ConnSnapshot -> IO (Either StoreError ())
importConnSnapshot db userId ConnSnapshot {version, connId, servers, sndBodies, tables} = runExceptT $ do
  unless (version == snapshotVersion) $ throwE $ SEInternal "snapshot: unsupported version"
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
