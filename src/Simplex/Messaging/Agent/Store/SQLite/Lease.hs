{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE NamedFieldPuns #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | Tables of the connection lease (floating endpoints).
--
-- They live in the agent database but have their own list of migrations, recorded in their own table.
-- The main list is compared with the database by position, so a migration added to it here would fail
-- on a database where a later upstream migration was applied first, and the other way round.
-- These tables have no foreign keys to the main schema: a migration there can rebuild its tables
-- without knowing about these, and an agent without this module opens the database unchanged.
module Simplex.Messaging.Agent.Store.SQLite.Lease
  ( leaseMigrations,
    leaseMigrationsTable,
    migrateLeaseSchema,
    getConnHolds,
    setConnHolds,
    deleteConnLease,
    deleteOrphanConnLeases,
    getNotHeldConnIds,
    connHasWork,
    setDeviceConn,
    getDeviceConn,
  )
where

import Control.Exception (onException)
import Data.Functor (($>))
import Data.Int (Int64)
import Data.List (sortOn)
import Data.Set (Set)
import Data.Word (Word16)
import qualified Data.Set as S
import Database.SQLite.Simple (Only (..), Query (..))
import Database.SQLite.Simple.QQ (sql)
import Simplex.Messaging.Agent.Protocol (ConnId)
import Simplex.Messaging.Agent.Store.SQLite (closeDBStore, migrateDBSchema)
import Simplex.Messaging.Agent.Store.SQLite.Common (DBOpts (..), DBStore)
import Simplex.Messaging.Agent.Store.SQLite.DB (BoolInt (..))
import qualified Simplex.Messaging.Agent.Store.SQLite.DB as DB
import Simplex.Messaging.Agent.Store.Shared (Migration (..), MigrationConfig (..), MigrationError)

leaseMigrationsTable :: Query
leaseMigrationsTable = "lease_migrations"

schemaMigrations :: [(String, Query, Maybe Query)]
schemaMigrations =
  [ ("l20261215_conn_leases", l20261215_conn_leases, Just down_l20261215_conn_leases),
    ("l20261216_device_conns", l20261216_device_conns, Just down_l20261216_device_conns)
  ]

-- | The list of lease migrations in ascending order by date
leaseMigrations :: [Migration]
leaseMigrations = sortOn name $ map migration schemaMigrations
  where
    migration (name, up, down) = Migration {name, up = fromQuery up, down = fromQuery <$> down}

-- a connection without a row is held by this device
l20261215_conn_leases :: Query
l20261215_conn_leases =
  [sql|
CREATE TABLE conn_leases(
  conn_id BLOB NOT NULL PRIMARY KEY,
  holds INTEGER NOT NULL
) STRICT, WITHOUT ROWID;
|]

down_l20261215_conn_leases :: Query
down_l20261215_conn_leases =
  [sql|
DROP TABLE conn_leases;
|]

-- connections to the other devices of the user
l20261216_device_conns :: Query
l20261216_device_conns =
  [sql|
CREATE TABLE device_conns(
  conn_id BLOB NOT NULL PRIMARY KEY,
  lease_version INTEGER NOT NULL
) STRICT, WITHOUT ROWID;
|]

down_l20261216_device_conns :: Query
down_l20261216_device_conns =
  [sql|
DROP TABLE device_conns;
|]

-- | Runs the lease migrations on a store that has the main schema. Closes the store on error.
-- An empty list removes the lease tables (given the confirmation to migrate down).
-- No backup and no vacuum here: both belong to the main list, and a second backup would replace the first.
migrateLeaseSchema :: DBOpts -> MigrationConfig -> [Migration] -> DBStore -> IO (Either MigrationError DBStore)
migrateLeaseSchema opts MigrationConfig {confirm} migrations st = do
  r <- migrateDBSchema st opts {vacuum = False} (Just leaseMigrationsTable) migrations (MigrationConfig confirm Nothing) `onException` closeDBStore st
  case r of
    Right () -> pure $ Right st
    Left e -> closeDBStore st $> Left e

getConnHolds :: DB.Connection -> ConnId -> IO Bool
getConnHolds db connId = holds <$> DB.query db "SELECT holds FROM conn_leases WHERE conn_id = ?" (Only connId)
  where
    holds = \case
      Only (BI h) : _ -> h
      [] -> True

setConnHolds :: DB.Connection -> ConnId -> Bool -> IO ()
setConnHolds db connId holds =
  DB.execute
    db
    [sql|
      INSERT INTO conn_leases (conn_id, holds) VALUES (?, ?)
      ON CONFLICT (conn_id) DO UPDATE SET holds = EXCLUDED.holds
    |]
    (connId, BI holds)

deleteConnLease :: DB.Connection -> ConnId -> IO ()
deleteConnLease db connId = DB.execute db "DELETE FROM conn_leases WHERE conn_id = ?" (Only connId)

-- | Rows are not removed with the connection (no foreign key), so they are removed here.
deleteOrphanConnLeases :: DB.Connection -> IO ()
deleteOrphanConnLeases db = do
  DB.execute_ db "DELETE FROM conn_leases WHERE conn_id NOT IN (SELECT conn_id FROM connections)"
  DB.execute_ db "DELETE FROM device_conns WHERE conn_id NOT IN (SELECT conn_id FROM connections)"

getNotHeldConnIds :: DB.Connection -> IO (Set ConnId)
getNotHeldConnIds db = S.fromList . map fromOnly <$> DB.query_ db "SELECT conn_id FROM conn_leases WHERE holds = 0"

-- | The connection has messages to deliver or commands to run: it cannot be given away yet.
connHasWork :: DB.Connection -> ConnId -> IO Bool
connHasWork db connId = do
  ds :: [Only Int64] <- DB.query db "SELECT 1 FROM snd_message_deliveries WHERE conn_id = ? AND failed = 0 LIMIT 1" (Only connId)
  cs :: [Only Int64] <- DB.query db "SELECT 1 FROM commands WHERE conn_id = ? AND failed = 0 LIMIT 1" (Only connId)
  pure $ not (null ds && null cs)

-- | Marks the connection as a connection to another device of the user.
setDeviceConn :: DB.Connection -> ConnId -> Word16 -> IO ()
setDeviceConn db connId v =
  DB.execute
    db
    [sql|
      INSERT INTO device_conns (conn_id, lease_version) VALUES (?, ?)
      ON CONFLICT (conn_id) DO UPDATE SET lease_version = EXCLUDED.lease_version
    |]
    (connId, v)

-- | The lease version of a connection to another device of the user.
getDeviceConn :: DB.Connection -> ConnId -> IO (Maybe Word16)
getDeviceConn db connId = version <$> DB.query db "SELECT lease_version FROM device_conns WHERE conn_id = ?" (Only connId)
  where
    version = \case
      Only v : _ -> Just v
      [] -> Nothing
