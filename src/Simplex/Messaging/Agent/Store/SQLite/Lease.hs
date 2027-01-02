{-# LANGUAGE DuplicateRecordFields #-}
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
    connHasRatchet,
    setDeviceConn,
    prepareDeviceConn,
    getDeviceConn,
    getDeviceConnIds,
    getUserDeviceConnIds,
    getUserMemberDeviceConnIds,
    setDevicePeerConfirmed,
    userDevicesConfirmed,
    userDevicesPending,
    getUserDeviceConnsConfirmed,
    setDeviceConnForgotten,
    deviceConnForgotten,
    getDeviceConnGone,
    setDeviceRcvLost,
    getDevicesRcvLost,
    setDeviceRcvAuth,
    getDevicesRcvAuth,
    getUserDevicesRcvAuth,
    getUserForcedEpochs,
    keepConnLeaseTombstone,
    setUserLeft,
    getUserConnIdsAll,
    getUnackedRcvMsgIds,
    userLeft,
    setConnGrantedTo,
    getGrantedTo,
    sndMsgPending,
    sndNoticeState,
    getSndPendingNotice,
    getUndeliveredMsgIdsWith,
    getPendingSndMsgs,
    getLastInternalId,
    getSndTakenAfter,
    setSndTaken,
    watchSndTaken,
    getUnfinishedForces,
    getConnDeviceConnIds,
    getOrCreateDeviceId,
    ConnLease (..),
    getConnLease,
    setConnLease,
    setLeaseNotice,
    getLeaseNotice,
    deleteLeaseNotice,
    getLeaseBounds,
    LeaseGrant (..),
    createLeaseGrant,
    getLeaseGrants,
    getLeaseGrant,
    deleteLeaseGrant,
    deleteLeaseGrantTo,
    LeaseGrantState (..),
    getLeaseGrantState,
    getLeaseGrantMsg,
    setLeaseGrantMsg,
    deleteLeaseGrantSent,
    deviceConnLive,
    getUserConnLeases,
    saveGrantPart,
    getGrantParts,
    deleteGrantParts,
    LeaseLogEvent (..),
    LeaseLogEntry (..),
    createLeaseLog,
    getLeaseLog,
    getLeaseRequestsSent,
    setLeaseRequestSent,
    getLeaseRequestProbes,
    setLeaseRequestProbes,
    deleteLeaseRequests,
    setConnSendDirty,
    getConnSendDirty,
    markPendingSendsDirty,
    setConnReportPending,
    getConnReportPending,
    leaseStoreFilePath,
    markLeaseStoreRestored,
    leaseStoreMarked,
    clearLeaseStoreMarked,
    readLeaseIdFile,
    writeLeaseIdFile,
    getLeaseDbId,
    setLeaseDbId,
    getLeaseUserIds,
    setRestoredDeviceConns,
    getDeviceConnsRestoredResync,
    setDeviceRcvRestored,
    getUserDevicesRcvRestored,
    getUserDevicesRestoredWaiting,
    clearDeviceRestoredForgotten,
    forgetRestoredDevice,
    getDeviceConnsStateAsk,
    setDeviceStateAsk,
    setDeviceRemovalCommitted,
    getUserStateAskHeld,
    setDeviceRemovalsTold,
    clearDeviceStateAsk,
    setDeviceRcvRestoredEnd,
    setDeviceRcvLostUncommitted,
    getDevicesStateWait,
    getDeviceConnsLeft,
  )
where

import Control.Exception (IOException, onException, try)
import Control.Monad (forM_, unless, when)
import Data.ByteString.Char8 (ByteString)
import qualified Data.ByteString.Char8 as B
import Data.Functor (($>))
import Data.Int (Int64)
import Data.List (sortOn)
import qualified Data.Map.Strict as M
import Data.Set (Set)
import Data.Text (Text)
import qualified Data.Text as T
import Data.Time.Clock (UTCTime, getCurrentTime)
import Data.Word (Word16)
import qualified Data.Set as S
import Database.SQLite.Simple (Only (..), Query (..))
import Database.SQLite.Simple.QQ (sql)
import Simplex.Messaging.Agent.Lease.Protocol (Epoch (..), noEpoch)
import Simplex.Messaging.Agent.Protocol (AMessage, ConnId, UserId)
import Simplex.Messaging.Agent.Store.SQLite (closeDBStore, migrateDBSchema)
import Simplex.Messaging.Agent.Store.SQLite.Common (DBOpts (..), DBStore (..))
import Simplex.Messaging.Agent.Store.SQLite.DB (BoolInt (..))
import qualified Simplex.Messaging.Agent.Store.SQLite.DB as DB
import Simplex.Messaging.Agent.Store.Shared (Migration (..), MigrationConfig (..), MigrationError)
import Simplex.Messaging.Encoding.String (strDecode, strEncode)
import System.Directory (doesFileExist, removeFile, renameFile)

leaseMigrationsTable :: Query
leaseMigrationsTable = "lease_migrations"

schemaMigrations :: [(String, Query, Maybe Query)]
schemaMigrations =
  [ ("l20261215_conn_leases", l20261215_conn_leases, Just down_l20261215_conn_leases),
    ("l20261216_device_conns", l20261216_device_conns, Just down_l20261216_device_conns),
    ("l20261217_lease_epochs", l20261217_lease_epochs, Just down_l20261217_lease_epochs),
    ("l20261218_lease_log", l20261218_lease_log, Just down_l20261218_lease_log),
    ("l20261219_lease_user_devices", l20261219_lease_user_devices, Just down_l20261219_lease_user_devices),
    ("l20261220_device_forgotten", l20261220_device_forgotten, Just down_l20261220_device_forgotten),
    ("l20261221_lease_left", l20261221_lease_left, Just down_l20261221_lease_left),
    ("l20261222_device_peer_confirmed", l20261222_device_peer_confirmed, Just down_l20261222_device_peer_confirmed),
    ("l20261224_lease_snd_taken", l20261224_lease_snd_taken, Just down_l20261224_lease_snd_taken),
    ("l20261225_lease_notices", l20261225_lease_notices, Just down_l20261225_lease_notices),
    ("l20261226_lease_grant_sent", l20261226_lease_grant_sent, Just down_l20261226_lease_grant_sent),
    ("l20261227_device_peer_confirmed_msg", l20261227_device_peer_confirmed_msg, Just down_l20261227_device_peer_confirmed_msg),
    ("l20261228_device_rcv_lost", l20261228_device_rcv_lost, Just down_l20261228_device_rcv_lost),
    ("l20261229_device_rcv_auth", l20261229_device_rcv_auth, Just down_l20261229_device_rcv_auth),
    ("l20261230_grant_parts_fe", l20261230_grant_parts_fe, Just down_l20261230_grant_parts_fe),
    ("l20270116_e9q3_request_counts", l20270116_e9q3_request_counts, Just down_l20270116_e9q3_request_counts),
    ("l20270117_e9vf3b_send_dirty", l20270117_e9vf3b_send_dirty, Just down_l20270117_e9vf3b_send_dirty),
    ("l20270118_e9vf10_restore", l20270118_e9vf10_restore, Just down_l20270118_e9vf10_restore),
    ("l20270118_e9vf10b_state_ask", l20270118_e9vf10b_state_ask, Just down_l20270118_e9vf10b_state_ask),
    ("l20270119_e9vf10b_forget_rearmed", l20270119_e9vf10b_forget_rearmed, Just down_l20270119_e9vf10b_forget_rearmed),
    ("l20270119_e9vf10b_removal_told", l20270119_e9vf10b_removal_told, Just down_l20270119_e9vf10b_removal_told)
  ]

-- | The list of lease migrations in ascending order by date
leaseMigrations :: [Migration]
leaseMigrations = sortOn name $ map migration schemaMigrations
  where
    migration (name, up, down) = Migration {name, up = fromQuery up, down = fromQuery <$> down}

-- a connection without a row is held by this device
-- The ID of this device in lease epochs is per user: the devices of one user (profile) do not learn
-- an ID that the devices of another user of this agent see. lease_device (one ID for the agent) is not used.
l20261219_lease_user_devices :: Query
l20261219_lease_user_devices =
  [sql|
CREATE TABLE lease_user_devices(
  user_id INTEGER NOT NULL PRIMARY KEY,
  device_id BLOB NOT NULL
) STRICT, WITHOUT ROWID;
|]

down_l20261219_lease_user_devices :: Query
down_l20261219_lease_user_devices =
  [sql|
DROP TABLE lease_user_devices;
|]

-- A device that the user removed from the profile without asking it (forgot), or that another device removed: it is
-- not asked for connections and gets none, but its connection stays until it says that it left. Until then its
-- notices of forced takeovers are read, and it gets the notices of this device (E8 e9a30, "drain + fence").
l20261220_device_forgotten :: Query
l20261220_device_forgotten =
  [sql|
ALTER TABLE device_conns ADD COLUMN forgotten INTEGER NOT NULL DEFAULT 0;
|]

-- | The users whose device left (it was removed or forgotten on another device): it accepts no grants. The device that
-- a connection was given to: when it leaves, a connection that it did not give back is taken by force.
l20261221_lease_left :: Query
l20261221_lease_left =
  [sql|
CREATE TABLE lease_users_left(
  user_id INTEGER NOT NULL PRIMARY KEY
) STRICT;
ALTER TABLE conn_leases ADD COLUMN granted_to BLOB;
|]

-- | The other device confirmed this one (LMConfirmed). The devices that were confirmed before have it.
l20261222_device_peer_confirmed :: Query
l20261222_device_peer_confirmed =
  [sql|
ALTER TABLE device_conns ADD COLUMN peer_confirmed INTEGER NOT NULL DEFAULT 0;
UPDATE device_conns SET peer_confirmed = 1 WHERE lease_version > 0;
|]

-- | The messages of the client that the agent of this device took for a connection that the client watches (E9d2).
-- The row with the number 0 says that the connection is watched. The table is not a part of the state that goes to
-- another device with the connection: the messages table is, so it has the messages that other devices sent.
l20261224_lease_snd_taken :: Query
l20261224_lease_snd_taken =
  [sql|
CREATE TABLE lease_snd_taken(
  conn_id BLOB NOT NULL,
  internal_id INTEGER NOT NULL,
  PRIMARY KEY (conn_id, internal_id)
) STRICT;
|]

down_l20261224_lease_snd_taken :: Query
down_l20261224_lease_snd_taken =
  [sql|
DROP TABLE lease_snd_taken;
|]

-- | The last message of the connection to the device (sent or received) when the device confirmed this one
-- (LMConfirmed): a message of this device with a later number was put into the queue after the device confirmed,
-- so every copy of it reaches the device when the device processes lease messages of this one. A notice of a forced
-- takeover that waits in the queue is used again only then (E9f3; E8, F11, Q3: a copy that the router accepted
-- before the confirmation was dropped by the device, and the same message sent again is dropped as a duplicate).
-- The devices that confirmed before this migration get the last message of now: what waits for them is not used
-- again, a new notice is sent once.
l20261227_device_peer_confirmed_msg :: Query
l20261227_device_peer_confirmed_msg =
  [sql|
ALTER TABLE device_conns ADD COLUMN peer_confirmed_msg_id INTEGER;
UPDATE device_conns
SET peer_confirmed_msg_id = COALESCE((SELECT c.last_internal_msg_id FROM connections c WHERE c.conn_id = device_conns.conn_id), 0)
WHERE peer_confirmed = 1;
|]

down_l20261227_device_peer_confirmed_msg :: Query
down_l20261227_device_peer_confirmed_msg =
  [sql|
ALTER TABLE device_conns DROP COLUMN peer_confirmed_msg_id;
|]

-- | A message of the device was lost here: it could not be decrypted (E9f3; E8, F18, Q1). It can have been a notice
-- of a forced takeover or of a removal, so the lease fence of the user stays closed until the device sent what it
-- knows of the leases again and then its confirmation (deviceLeaseState), after the ratchet is agreed again.
l20261228_device_rcv_lost :: Query
l20261228_device_rcv_lost =
  [sql|
ALTER TABLE device_conns ADD COLUMN rcv_lost INTEGER NOT NULL DEFAULT 0;
|]

down_l20261228_device_rcv_lost :: Query
down_l20261228_device_rcv_lost =
  [sql|
ALTER TABLE device_conns DROP COLUMN rcv_lost;
|]

-- | The router of a receive queue of this device connection answered AUTH to this device (E9f3b; E8, F11, Q1 (b)): the
-- queue is not at the router, and this device did not delete it. The other device counts a notice that its router
-- refused with AUTH as read (the device deleted its queue, it left), and a router that lost its queues (reset, or
-- restored from a backup) refuses it while this device lives. So what was in the queue and what came since is lost,
-- and messages read from the queue later, when the router has it again, can be older than the loss. The model's
-- quarantine (LeaseX, AuthFail): the lease fence of the user stays closed and this device asks for no connection and
-- takes none by force while the device connection is there. It is not cleared by a message of the device: a message
-- in a queue restored from a backup can have been sent before the loss.
l20261229_device_rcv_auth :: Query
l20261229_device_rcv_auth =
  [sql|
ALTER TABLE device_conns ADD COLUMN rcv_auth INTEGER NOT NULL DEFAULT 0;
|]

down_l20261229_device_rcv_auth :: Query
down_l20261229_device_rcv_auth =
  [sql|
ALTER TABLE device_conns DROP COLUMN rcv_auth;
|]

-- | E9vf1 (E8, F30): the parts of a grant received are kept by its chain (fe) too. Epochs are taken from each device's
-- own view and the epoch of a device can go down to the start of a newer chain (processForcedNotice), so two grants of
-- one device can have the same epoch in different chains; (fe, epoch) is unique for a device. Without fe in the key,
-- the parts of an older grant that come late (a part that was lost and sent again, resendExpiredGrants) were mixed
-- with the parts of the newer one. The rows of before keep fe = noEpoch: a grant of a chain that started with no
-- forced takeover, the usual one, is completed by its next parts, and a grant of another chain whose parts were
-- received in part before the upgrade is not completed (its connection is taken by force).
l20261230_grant_parts_fe :: Query
l20261230_grant_parts_fe =
  [sql|
CREATE TABLE lease_grant_parts_fe(
  from_conn_id BLOB NOT NULL,
  conn_id BLOB NOT NULL,
  fe_n INTEGER NOT NULL,
  fe_dev BLOB NOT NULL,
  epoch_n INTEGER NOT NULL,
  epoch_dev BLOB NOT NULL,
  part_no INTEGER NOT NULL,
  part BLOB NOT NULL,
  PRIMARY KEY (from_conn_id, conn_id, fe_n, fe_dev, epoch_n, epoch_dev, part_no)
) STRICT, WITHOUT ROWID;
INSERT INTO lease_grant_parts_fe (from_conn_id, conn_id, fe_n, fe_dev, epoch_n, epoch_dev, part_no, part)
  SELECT from_conn_id, conn_id, 0, x'', epoch_n, epoch_dev, part_no, part FROM lease_grant_parts;
DROP TABLE lease_grant_parts;
ALTER TABLE lease_grant_parts_fe RENAME TO lease_grant_parts;
|]

down_l20261230_grant_parts_fe :: Query
down_l20261230_grant_parts_fe =
  [sql|
CREATE TABLE lease_grant_parts_old(
  from_conn_id BLOB NOT NULL,
  conn_id BLOB NOT NULL,
  epoch_n INTEGER NOT NULL,
  epoch_dev BLOB NOT NULL,
  part_no INTEGER NOT NULL,
  part BLOB NOT NULL,
  PRIMARY KEY (from_conn_id, conn_id, epoch_n, epoch_dev, part_no)
) STRICT, WITHOUT ROWID;
INSERT OR IGNORE INTO lease_grant_parts_old (from_conn_id, conn_id, epoch_n, epoch_dev, part_no, part)
  SELECT from_conn_id, conn_id, epoch_n, epoch_dev, part_no, part FROM lease_grant_parts;
DROP TABLE lease_grant_parts;
ALTER TABLE lease_grant_parts_old RENAME TO lease_grant_parts;
|]

-- | E9q3: the requests of this device to another device of the user since a message of that device came, kept over a
-- restart of the agent (they were in memory only, E9q, E9v5): for the device connection and the connection asked for,
-- the time of the last request and the number of the requests; for the device connection, the number of the probes.
-- They drive the back-off for each connection, the limit of the requests without a message of the device and the
-- probes past it (sendLeaseRequest). A message of the device deletes its rows (deviceHeard), and the rows of a device
-- connection that was deleted go with deleteOrphanConnLeases. The connection asked for is one that this device does
-- not have, so it has no foreign key (as all lease tables).
l20270116_e9q3_request_counts :: Query
l20270116_e9q3_request_counts =
  [sql|
CREATE TABLE lease_requests_sent(
  device_conn_id BLOB NOT NULL,
  conn_id BLOB NOT NULL,
  sent_at TEXT NOT NULL,
  sent_count INTEGER NOT NULL,
  PRIMARY KEY (device_conn_id, conn_id)
) STRICT, WITHOUT ROWID;
CREATE TABLE lease_request_probes(
  device_conn_id BLOB NOT NULL PRIMARY KEY,
  probes INTEGER NOT NULL
) STRICT, WITHOUT ROWID;
|]

down_l20270116_e9q3_request_counts :: Query
down_l20270116_e9q3_request_counts =
  [sql|
DROP TABLE lease_request_probes;
DROP TABLE lease_requests_sent;
|]

-- | E9vf3b, R-REPORT (E8, task 322): the connection is "dirty" on this device: a SEND of it to the peer that this device
-- made while it held the connection may reach the router at a time that this device does not know. A try that failed
-- after the router may have got it, an answer later than δ after the fence check, or a delivery that waited when the
-- agent started (markPendingSendsDirty). Kept over a restart: the case it is for is a device that is suspended or
-- killed with a SEND in its socket or in a proxy, and that reads the notice of a forced takeover after it starts again.
-- It is cleared when the device sends its report (LMReport). Per connection, not per epoch, and it stays when the
-- connection is given away.
-- report_pending (E8, task 322 comment 944): a report of another device came for the chain of the forced takeover that
-- this connection is in here (fe = e), and the extra agreement of the keys was not started yet: it starts when this
-- device holds the connection and its keys are agreed (RSOk), also after a restart. A report comes while the forcer
-- still waits for its takeover to end, so it is kept, not acted on at once.
l20270117_e9vf3b_send_dirty :: Query
l20270117_e9vf3b_send_dirty =
  [sql|
ALTER TABLE conn_leases ADD COLUMN send_dirty INTEGER NOT NULL DEFAULT 0;
ALTER TABLE conn_leases ADD COLUMN report_pending INTEGER NOT NULL DEFAULT 0;
|]

down_l20270117_e9vf3b_send_dirty :: Query
down_l20270117_e9vf3b_send_dirty =
  [sql|
ALTER TABLE conn_leases DROP COLUMN report_pending;
ALTER TABLE conn_leases DROP COLUMN send_dirty;
|]

-- | R-RESTORE (E9vf10; E8, followups §11.1; Kacper, 2026-12-31). lease_db_identity: a random ID of this database, new
-- at every start of the agent, that the agent also writes into a file next to the database (leaseIdFile). A database
-- that was imported (the chat marks it, markLeaseStoreRestored), or put in place of the database that wrote the file
-- (a copy from another time or another device), has an ID that the file does not have: the agent then drops every
-- lease that the database holds before it does anything else (restoreLeasesOnStart). rcv_restored: the quarantine
-- after a restore, for each confirmed device connection: 1 until the agent started the agreement of new keys with the
-- device, 2 after it, 0 after the device sent what it knows of the leases again (LMStateEnd). While it is not 0 the
-- fence is closed (rcv_lost is set with it) and this device asks for no connection and takes none by force.
l20270118_e9vf10_restore :: Query
l20270118_e9vf10_restore =
  [sql|
CREATE TABLE lease_db_identity(
  db_identity_id INTEGER PRIMARY KEY CHECK (db_identity_id = 1),
  db_id BLOB NOT NULL
) STRICT;
ALTER TABLE device_conns ADD COLUMN rcv_restored INTEGER NOT NULL DEFAULT 0;
|]

-- | E9vf10c (E8, research/E8-check-E9vf10-forget.md). rcv_restored 3: the user forgot a device that the restore
-- quarantine waited for, and this device waits for what the other device knows of the leases after it forgot that
-- device too (LMStateDone with state_ask, the ID of the request that the client sent after the removal was committed).
-- removal_committed: the removal of this forgotten device was committed (the other devices were told): a message of
-- it that cannot be decrypted then is not a loss any more (E8, F22 (d): it is fenced for good).
l20270118_e9vf10b_state_ask :: Query
l20270118_e9vf10b_state_ask =
  [sql|
ALTER TABLE device_conns ADD COLUMN state_ask INTEGER;
ALTER TABLE device_conns ADD COLUMN removal_committed INTEGER NOT NULL DEFAULT 0;
|]

down_l20270118_e9vf10b_state_ask :: Query
down_l20270118_e9vf10b_state_ask =
  [sql|
ALTER TABLE device_conns DROP COLUMN removal_committed;
ALTER TABLE device_conns DROP COLUMN state_ask;
|]

-- | E9vf10c (E8's re-check, 6 (i)): forget_rearmed, the forget of this device made the other devices wait for their
-- state again (forgetRestoredDevice, or the restore for a device forgotten before the backup). Only the commit of such
-- a removal clears the device's loss and ignores its later losses (setDeviceRemovalCommitted): the state requests that
-- follow it cover what the device could still have done. Any other forgotten device stays fenced until it is gone
-- (E8, F22 Q2).
l20270119_e9vf10b_forget_rearmed :: Query
l20270119_e9vf10b_forget_rearmed =
  [sql|
ALTER TABLE device_conns ADD COLUMN forget_rearmed INTEGER NOT NULL DEFAULT 0;
|]

down_l20270119_e9vf10b_forget_rearmed :: Query
down_l20270119_e9vf10b_forget_rearmed =
  [sql|
ALTER TABLE device_conns DROP COLUMN forget_rearmed;
|]

-- | E9vf10c (E8's re-check 2, N1): removal_told, the client committed the removal of this forgotten device (it told the
-- other devices), whether or not its forget made the others wait again. Set at every commit (setDeviceRemovalCommitted)
-- and, for the removals committed before this column, when the client starts (setDeviceRemovalsTold). A forgotten
-- device whose removal was told does not hold the state requests (getUserStateAskHeld), and a later restore does not
-- count its forget as one that makes the others wait again: no commit of it is pending.
l20270119_e9vf10b_removal_told :: Query
l20270119_e9vf10b_removal_told =
  [sql|
ALTER TABLE device_conns ADD COLUMN removal_told INTEGER NOT NULL DEFAULT 0;
|]

down_l20270119_e9vf10b_removal_told :: Query
down_l20270119_e9vf10b_removal_told =
  [sql|
ALTER TABLE device_conns DROP COLUMN removal_told;
|]

down_l20270118_e9vf10_restore :: Query
down_l20270118_e9vf10_restore =
  [sql|
ALTER TABLE device_conns DROP COLUMN rcv_restored;
DROP TABLE lease_db_identity;
|]

down_l20261222_device_peer_confirmed :: Query
down_l20261222_device_peer_confirmed =
  [sql|
ALTER TABLE device_conns DROP COLUMN peer_confirmed;
|]

-- | The notices of forced takeovers (LMForced) of connections that this device does not have yet: it gets its
-- connections with grants, and must refuse a grant of an older chain also for a connection that it never had
-- (E8, F9). The epoch is the newest one of the notices; it is the epoch and the start of the chain (fs) that
-- acceptGrant compares a grant with. Apart from conn_leases: a row there without a connection means that the
-- connection was deleted, and is removed when any user is deleted (deleteOrphanConnLeases). These rows belong to
-- the user whose device sent the notice, are read for this user only, and are removed with this user or when a
-- grant of the connection is accepted.
l20261225_lease_notices :: Query
l20261225_lease_notices =
  [sql|
CREATE TABLE lease_notices(
  conn_id BLOB NOT NULL,
  user_id INTEGER NOT NULL,
  epoch_n INTEGER NOT NULL,
  epoch_dev BLOB NOT NULL,
  PRIMARY KEY (conn_id, user_id)
) STRICT, WITHOUT ROWID;
|]

down_l20261225_lease_notices :: Query
down_l20261225_lease_notices =
  [sql|
DROP TABLE lease_notices;
|]

-- | The message of the device connection that carries the last part of the grant, once all its parts are in the
-- delivery queue (E9g2). Without it an agent that starts cannot tell a grant whose parts wait in the queue from a
-- grant that was never put there, and puts every grant that is not sent into the queue again.
l20261226_lease_grant_sent :: Query
l20261226_lease_grant_sent =
  [sql|
ALTER TABLE lease_grants ADD COLUMN last_msg_id INTEGER;
CREATE INDEX idx_lease_grants_last_msg_id ON lease_grants(to_conn_id, last_msg_id);
|]

down_l20261226_lease_grant_sent :: Query
down_l20261226_lease_grant_sent =
  [sql|
DROP INDEX idx_lease_grants_last_msg_id;
ALTER TABLE lease_grants DROP COLUMN last_msg_id;
|]

down_l20261221_lease_left :: Query
down_l20261221_lease_left =
  [sql|
ALTER TABLE conn_leases DROP COLUMN granted_to;
DROP TABLE lease_users_left;
|]

down_l20261220_device_forgotten :: Query
down_l20261220_device_forgotten =
  [sql|
ALTER TABLE device_conns DROP COLUMN forgotten;
|]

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

-- epoch: the highest lease epoch known; fe: the forced epoch that the lease of the holder descends from;
-- fs: the highest forced epoch seen.
-- lease_grants: grants made and not yet in the delivery queue; lease_grant_parts: parts of a grant received.
l20261217_lease_epochs :: Query
l20261217_lease_epochs =
  [sql|
ALTER TABLE conn_leases ADD COLUMN epoch_n INTEGER NOT NULL DEFAULT 0;
ALTER TABLE conn_leases ADD COLUMN epoch_dev BLOB NOT NULL DEFAULT x'';
ALTER TABLE conn_leases ADD COLUMN fe_n INTEGER NOT NULL DEFAULT 0;
ALTER TABLE conn_leases ADD COLUMN fe_dev BLOB NOT NULL DEFAULT x'';
ALTER TABLE conn_leases ADD COLUMN fs_n INTEGER NOT NULL DEFAULT 0;
ALTER TABLE conn_leases ADD COLUMN fs_dev BLOB NOT NULL DEFAULT x'';

CREATE TABLE lease_device(
  device_id BLOB NOT NULL PRIMARY KEY
) STRICT, WITHOUT ROWID;

CREATE TABLE lease_grants(
  conn_id BLOB NOT NULL PRIMARY KEY,
  to_conn_id BLOB NOT NULL,
  epoch_n INTEGER NOT NULL,
  epoch_dev BLOB NOT NULL,
  fe_n INTEGER NOT NULL,
  fe_dev BLOB NOT NULL,
  snapshot BLOB NOT NULL
) STRICT, WITHOUT ROWID;

CREATE TABLE lease_grant_parts(
  from_conn_id BLOB NOT NULL,
  conn_id BLOB NOT NULL,
  epoch_n INTEGER NOT NULL,
  epoch_dev BLOB NOT NULL,
  part_no INTEGER NOT NULL,
  part BLOB NOT NULL,
  PRIMARY KEY (from_conn_id, conn_id, epoch_n, epoch_dev, part_no)
) STRICT, WITHOUT ROWID;
|]

down_l20261217_lease_epochs :: Query
down_l20261217_lease_epochs =
  [sql|
DROP TABLE lease_grant_parts;
DROP TABLE lease_grants;
DROP TABLE lease_device;
ALTER TABLE conn_leases DROP COLUMN fs_dev;
ALTER TABLE conn_leases DROP COLUMN fs_n;
ALTER TABLE conn_leases DROP COLUMN fe_dev;
ALTER TABLE conn_leases DROP COLUMN fe_n;
ALTER TABLE conn_leases DROP COLUMN epoch_dev;
ALTER TABLE conn_leases DROP COLUMN epoch_n;
|]

-- every change of the holder on this device, written in the transaction that makes it
l20261218_lease_log :: Query
l20261218_lease_log =
  [sql|
CREATE TABLE lease_log(
  lease_log_id INTEGER PRIMARY KEY AUTOINCREMENT,
  log_ts TEXT NOT NULL,
  conn_id BLOB NOT NULL,
  log_event TEXT NOT NULL,
  epoch_n INTEGER NOT NULL,
  epoch_dev BLOB NOT NULL
) STRICT;

CREATE INDEX idx_lease_log_conn_id ON lease_log(conn_id);
|]

down_l20261218_lease_log :: Query
down_l20261218_lease_log =
  [sql|
DROP INDEX idx_lease_log_conn_id;
DROP TABLE lease_log;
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
  DB.execute_ db "DELETE FROM lease_log WHERE conn_id NOT IN (SELECT conn_id FROM connections)"
  DB.execute_ db "DELETE FROM conn_leases WHERE conn_id NOT IN (SELECT conn_id FROM connections)"
  DB.execute_ db "DELETE FROM device_conns WHERE conn_id NOT IN (SELECT conn_id FROM connections)"
  DB.execute_ db "DELETE FROM lease_grants WHERE to_conn_id NOT IN (SELECT conn_id FROM connections)"
  DB.execute_ db "DELETE FROM lease_grant_parts WHERE from_conn_id NOT IN (SELECT conn_id FROM connections)"
  DB.execute_ db "DELETE FROM lease_user_devices WHERE user_id NOT IN (SELECT user_id FROM users)"
  DB.execute_ db "DELETE FROM lease_requests_sent WHERE device_conn_id NOT IN (SELECT conn_id FROM connections)"
  DB.execute_ db "DELETE FROM lease_request_probes WHERE device_conn_id NOT IN (SELECT conn_id FROM connections)"
  -- The notices for connections that this device does not have (lease_notices) have no connection by definition:
  -- they stay while their user does, also when another user is deleted (E8, F9).
  DB.execute_ db "DELETE FROM lease_notices WHERE user_id NOT IN (SELECT user_id FROM users WHERE deleted = 0)"

-- | Marks the connection dirty (see l20270117_e9vf3b_send_dirty), or clears the mark. A connection without a row is
-- held: its row is made, held. setConnLease and setConnHolds keep the mark.
setConnSendDirty :: DB.Connection -> ConnId -> Bool -> IO ()
setConnSendDirty db connId dirty
  | dirty =
      DB.execute
        db
        [sql|
          INSERT INTO conn_leases (conn_id, holds, send_dirty) VALUES (?, 1, 1)
          ON CONFLICT (conn_id) DO UPDATE SET send_dirty = 1
        |]
        (Only connId)
  | otherwise = DB.execute db "UPDATE conn_leases SET send_dirty = 0 WHERE conn_id = ?" (Only connId)

getConnSendDirty :: DB.Connection -> ConnId -> IO Bool
getConnSendDirty db connId = dirty <$> DB.query db "SELECT send_dirty FROM conn_leases WHERE conn_id = ?" (Only connId)
  where
    dirty = \case
      Only (BI d) : _ -> d
      [] -> False

-- | A report for the chain of the connection's forced takeover waits for the extra agreement of the keys (see
-- l20270117_e9vf3b_send_dirty), or it was started. Only a connection with a lease row (its fe is a forced epoch).
setConnReportPending :: DB.Connection -> ConnId -> Bool -> IO ()
setConnReportPending db connId pending = DB.execute db "UPDATE conn_leases SET report_pending = ? WHERE conn_id = ?" (BI pending, connId)

getConnReportPending :: DB.Connection -> ConnId -> IO Bool
getConnReportPending db connId = pending <$> DB.query db "SELECT report_pending FROM conn_leases WHERE conn_id = ?" (Only connId)
  where
    pending = \case
      Only (BI p) : _ -> p
      [] -> False

-- | When the agent starts, before the deliveries resume (R-REPORT, case (c)): every connection that this device holds,
-- that is fenced (its user has a confirmed device connection, which is not being deleted), and that has a delivery
-- waiting, is marked dirty. A try may have been in flight when the process stopped, and the kernel or a proxy still
-- sends the bytes of a closed socket. The waiting delivery row is what persists of it, so no write is needed before
-- each send. Not the connections to the devices. Returns the connections marked.
markPendingSendsDirty :: DB.Connection -> IO [ConnId]
markPendingSendsDirty db = do
  connIds <-
    map fromOnly
      <$> DB.query_
        db
        [sql|
          SELECT DISTINCT d.conn_id FROM snd_message_deliveries d
          JOIN connections c ON c.conn_id = d.conn_id
          WHERE d.failed = 0 AND c.deleted = 0
            AND d.conn_id NOT IN (SELECT conn_id FROM device_conns)
            AND d.conn_id NOT IN (SELECT conn_id FROM conn_leases WHERE holds = 0)
            AND EXISTS (
              SELECT 1 FROM device_conns dc JOIN connections dcc ON dcc.conn_id = dc.conn_id
              WHERE dcc.user_id = c.user_id AND dc.lease_version > 0 AND dcc.deleted = 0 AND dcc.deleted_at_wait_delivery IS NULL
            )
        |]
  forM_ connIds $ \connId -> setConnSendDirty db connId True
  pure connIds

getNotHeldConnIds :: DB.Connection -> IO (Set ConnId)
getNotHeldConnIds db = S.fromList . map fromOnly <$> DB.query_ db "SELECT conn_id FROM conn_leases WHERE holds = 0"

-- | The connection has messages to deliver or commands to run: it cannot be given away yet.
connHasWork :: DB.Connection -> ConnId -> IO Bool
connHasWork db connId = do
  ds :: [Only Int64] <- DB.query db "SELECT 1 FROM snd_message_deliveries WHERE conn_id = ? AND failed = 0 LIMIT 1" (Only connId)
  cs :: [Only Int64] <- DB.query db "SELECT 1 FROM commands WHERE conn_id = ? AND failed = 0 LIMIT 1" (Only connId)
  pure $ not (null ds && null cs)

-- | The connection has the state of its ratchet. A device that does not hold the connection has none
-- (dropConnRatchet), and a device that took it by force has none until the keys are agreed with the peer (E9vf2).
connHasRatchet :: DB.Connection -> ConnId -> IO Bool
connHasRatchet db connId = do
  rs :: [Only Int64] <- DB.query db "SELECT 1 FROM ratchets WHERE conn_id = ? AND ratchet_state IS NOT NULL LIMIT 1" (Only connId)
  pure $ not $ null rs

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

-- | Marks the connection as a connection to a device that is not confirmed yet (version 0), unless it is marked.
prepareDeviceConn :: DB.Connection -> ConnId -> IO ()
prepareDeviceConn db connId =
  DB.execute db "INSERT INTO device_conns (conn_id, lease_version) VALUES (?, 0) ON CONFLICT (conn_id) DO NOTHING" (Only connId)

-- | The connections to the confirmed devices of the user: the devices that take part in the leases.
getDeviceConnIds :: DB.Connection -> IO [ConnId]
getDeviceConnIds db =
  map fromOnly
    <$> DB.query_
      db
      -- A row of a connection that was deleted (with its user, for example) is not a device connection.
      -- Also a connection that is being deleted (the device left or was removed; its last messages are delivered):
      -- its receiving queue is deleted, no notice of a takeover can come by it, and with it among the devices the
      -- fence had no queue to confirm and stayed closed until the deletion ended: the holder sent nothing.
      "SELECT d.conn_id FROM device_conns d JOIN connections c ON c.conn_id = d.conn_id WHERE d.lease_version > 0 AND c.deleted = 0 AND c.deleted_at_wait_delivery IS NULL ORDER BY d.conn_id"

-- | The connections to the confirmed devices of this user that are still members of the profile (not forgotten):
-- the devices that are asked for connections.
getUserMemberDeviceConnIds :: DB.Connection -> UserId -> IO [ConnId]
getUserMemberDeviceConnIds db userId =
  map fromOnly
    <$> DB.query
      db
      "SELECT d.conn_id FROM device_conns d JOIN connections c ON c.conn_id = d.conn_id WHERE d.lease_version > 0 AND d.forgotten = 0 AND c.deleted = 0 AND c.deleted_at_wait_delivery IS NULL AND c.user_id = ? ORDER BY d.conn_id"
      (Only userId)

-- | The other device confirmed this one (see l20261222_device_peer_confirmed): it records this also when this device
-- did not confirm it yet.
setDevicePeerConfirmed :: DB.Connection -> ConnId -> IO ()
setDevicePeerConfirmed db connId =
  -- with the last message of the connection at the first confirmation (see l20261227_device_peer_confirmed_msg)
  DB.execute
    db
    [sql|
      INSERT INTO device_conns (conn_id, lease_version, peer_confirmed, peer_confirmed_msg_id)
      VALUES (?, 0, 1, COALESCE((SELECT c.last_internal_msg_id FROM connections c WHERE c.conn_id = ?), 0))
      ON CONFLICT (conn_id) DO UPDATE SET
        peer_confirmed_msg_id = CASE WHEN peer_confirmed = 1 AND peer_confirmed_msg_id IS NOT NULL THEN peer_confirmed_msg_id ELSE EXCLUDED.peer_confirmed_msg_id END,
        peer_confirmed = 1
    |]
    (connId, connId)

-- | Every device of the user that this device confirmed (and did not forget) confirmed this device too.
userDevicesConfirmed :: DB.Connection -> UserId -> IO Bool
userDevicesConfirmed db userId =
  null
    <$> ( DB.query
            db
            "SELECT 1 FROM device_conns d JOIN connections c ON c.conn_id = d.conn_id WHERE d.lease_version > 0 AND d.forgotten = 0 AND d.peer_confirmed = 0 AND c.deleted = 0 AND c.deleted_at_wait_delivery IS NULL AND c.user_id = ? LIMIT 1"
            (Only userId) ::
            IO [Only Int]
        )

-- | A connection of the user for a device is neither confirmed on both devices nor dropped: it was prepared (the
-- invitation for a device that is added, lease_version 0) or this device confirmed it and the other did not yet.
-- A forced takeover does not end while there is one (E8, F6): this device knows of a device that it cannot notify.
-- Not a connection that is deleted, or forgotten (the device was removed).
userDevicesPending :: DB.Connection -> UserId -> IO Bool
userDevicesPending db userId =
  not . null
    <$> ( DB.query
            db
            "SELECT 1 FROM device_conns d JOIN connections c ON c.conn_id = d.conn_id WHERE (d.lease_version = 0 OR d.peer_confirmed = 0) AND d.forgotten = 0 AND c.deleted = 0 AND c.deleted_at_wait_delivery IS NULL AND c.user_id = ? LIMIT 1"
            (Only userId) ::
            IO [Only Int]
        )

-- | The connections to the devices of the user that this device confirmed and that confirmed this device: only such
-- a device processes a lease message of this device (a device drops the lease messages of a device that it did not
-- confirm), so only for these a notice of a forced takeover counts as sent (E8, F7, gap A). The forgotten ones too.
getUserDeviceConnsConfirmed :: DB.Connection -> UserId -> IO [ConnId]
getUserDeviceConnsConfirmed db userId =
  map fromOnly
    <$> DB.query
      db
      "SELECT d.conn_id FROM device_conns d JOIN connections c ON c.conn_id = d.conn_id WHERE d.lease_version > 0 AND d.peer_confirmed = 1 AND c.deleted = 0 AND c.deleted_at_wait_delivery IS NULL AND c.user_id = ? ORDER BY d.conn_id"
      (Only userId)

-- | The device was forgotten or removed (see l20261220_device_forgotten).
setDeviceConnForgotten :: DB.Connection -> ConnId -> IO ()
setDeviceConnForgotten db connId = DB.execute db "UPDATE device_conns SET forgotten = 1 WHERE conn_id = ?" (Only connId)

-- | A message of the device was lost (True), or the device confirmed this one after it sent what it knows of the
-- leases again (False). See l20261228_device_rcv_lost.
setDeviceRcvLost :: DB.Connection -> ConnId -> Bool -> IO ()
setDeviceRcvLost db connId lost = DB.execute db "UPDATE device_conns SET rcv_lost = ? WHERE conn_id = ?" (BI lost, connId)

-- | A message of one of these devices was lost and they did not send their leases again yet.
getDevicesRcvLost :: DB.Connection -> [ConnId] -> IO Bool
getDevicesRcvLost db = fmap or . mapM lost
  where
    lost connId = not . null <$> (DB.query db "SELECT 1 FROM device_conns WHERE conn_id = ? AND rcv_lost = 1" (Only connId) :: IO [Only Int])

-- | The router answered AUTH for the receive queue with this ID of the connection (see l20261229_device_rcv_auth).
-- Only while the queue is in the connection and not deleted here: this device marks a queue deleted before it deletes
-- it at the router (a rotation), and that AUTH is no loss. Nothing for a connection that is not to a device.
setDeviceRcvAuth :: DB.Connection -> ConnId -> ByteString -> IO ()
setDeviceRcvAuth db connId rcvId =
  DB.execute
    db
    "UPDATE device_conns SET rcv_auth = 1 WHERE conn_id = ? AND EXISTS (SELECT 1 FROM rcv_queues WHERE conn_id = ? AND rcv_id = ? AND deleted = 0)"
    (connId, connId, rcvId)

-- | The router of a receive queue of one of these device connections answered AUTH.
getDevicesRcvAuth :: DB.Connection -> [ConnId] -> IO Bool
getDevicesRcvAuth db = fmap or . mapM refused
  where
    refused connId = not . null <$> (DB.query db "SELECT 1 FROM device_conns WHERE conn_id = ? AND rcv_auth = 1" (Only connId) :: IO [Only Int])

-- | The router of a receive queue of a connection to a device of the user answered AUTH, and the connection is there.
getUserDevicesRcvAuth :: DB.Connection -> UserId -> IO Bool
getUserDevicesRcvAuth db userId = getUserDeviceConnIds db userId >>= getDevicesRcvAuth db

-- | The connections of the user of a device connection with the epoch of a forced takeover in their lease (the start
-- of the chain of the holder, or the newest notice that was read), the newest of the two, and the notices that this
-- device keeps for connections that it does not have (read from other devices, or kept when a connection was deleted
-- here, keepConnLeaseTombstone): what this device sends again to the other device (deviceLeaseState), in the order of
-- the connection IDs. Also a connection that is marked as deleted and waits for its deliveries.
getUserForcedEpochs :: DB.Connection -> ConnId -> IO [(ConnId, Epoch)]
getUserForcedEpochs db deviceConnId = do
  rows :: [(ConnId, Int64, ByteString, Int64, ByteString)] <-
    DB.query
      db
      [sql|
        SELECT l.conn_id, l.fe_n, l.fe_dev, l.fs_n, l.fs_dev FROM conn_leases l JOIN connections c ON c.conn_id = l.conn_id
        WHERE c.user_id = (SELECT user_id FROM connections WHERE conn_id = ?)
      |]
      (Only deviceConnId)
  notices :: [(ConnId, Int64, ByteString)] <-
    DB.query
      db
      "SELECT conn_id, epoch_n, epoch_dev FROM lease_notices WHERE user_id = (SELECT user_id FROM connections WHERE conn_id = ?)"
      (Only deviceConnId)
  let leased = [(connId, max (Epoch fen fed) (Epoch fsn fsd)) | (connId, fen, fed, fsn, fsd) <- rows]
      noticed = [(connId, Epoch en ed) | (connId, en, ed) <- notices]
  pure $ filter ((/= noEpoch) . snd) $ M.toAscList $ M.fromListWith max $ leased <> noticed

-- | A connection is deleted on this device: the newest epoch of a forced takeover that its lease knows is kept for its
-- user as a notice (lease_notices), and this device sends it again with its leases (getUserForcedEpochs). The
-- queues of a connection that another device holds are not deleted at the routers (deleteConnQueues), so that device
-- goes on writing in the chain of the takeover. A device that lost the notice of the takeover (it could not decrypt
-- it) would otherwise never get it again, and it could take a grant of the older chain while that device writes: two
-- writers (E8, F19, (ii)). The notice also refuses such a grant here if the connection comes back with one
-- (acceptGrant). Called before the connection record is deleted.
keepConnLeaseTombstone :: DB.Connection -> ConnId -> IO ()
keepConnLeaseTombstone db connId = do
  users :: [Only UserId] <- DB.query db "SELECT user_id FROM connections WHERE conn_id = ?" (Only connId)
  forM_ users $ \(Only userId) -> do
    ConnLease {fe, fs} <- getConnLease db connId
    let e = max fe fs
    when (e /= noEpoch) $ setLeaseNotice db userId connId e

-- | The messages of the connection that the client did not acknowledge, in order.
getUnackedRcvMsgIds :: DB.Connection -> ConnId -> IO [Int64]
getUnackedRcvMsgIds db connId =
  map fromOnly <$> DB.query db "SELECT internal_id FROM rcv_messages WHERE conn_id = ? AND user_ack = 0 ORDER BY internal_id" (Only connId)

-- | All connections of the user but the connections to the devices (one of them is locked when this is used, in the
-- processing of a lease message).
getUserConnIdsAll :: DB.Connection -> UserId -> IO [ConnId]
getUserConnIdsAll db userId =
  map fromOnly <$> DB.query db "SELECT conn_id FROM connections WHERE user_id = ? AND deleted = 0 AND conn_id NOT IN (SELECT conn_id FROM device_conns)" (Only userId)

setUserLeft :: DB.Connection -> Int64 -> Bool -> IO ()
setUserLeft db userId left
  | left = do
      DB.execute db "INSERT INTO lease_users_left (user_id) VALUES (?) ON CONFLICT (user_id) DO NOTHING" (Only userId)
      -- the parts of grants that did not all come: they are never accepted now
      devConns <- getUserDeviceConnIds db userId
      forM_ devConns $ \dc -> DB.execute db "DELETE FROM lease_grant_parts WHERE from_conn_id = ?" (Only dc)
  | otherwise = DB.execute db "DELETE FROM lease_users_left WHERE user_id = ?" (Only userId)

userLeft :: DB.Connection -> Int64 -> IO Bool
userLeft db userId = not . null <$> (DB.query db "SELECT 1 FROM lease_users_left WHERE user_id = ?" (Only userId) :: IO [Only Int])

setConnGrantedTo :: DB.Connection -> ConnId -> ConnId -> IO ()
setConnGrantedTo db connId deviceConnId = DB.execute db "UPDATE conn_leases SET granted_to = ? WHERE conn_id = ?" (deviceConnId, connId)

-- | The connections that this device gave to the device and does not have.
getGrantedTo :: DB.Connection -> ConnId -> IO [ConnId]
getGrantedTo db deviceConnId = map fromOnly <$> DB.query db "SELECT conn_id FROM conn_leases WHERE granted_to = ? AND holds = 0" (Only deviceConnId)

deviceConnForgotten :: DB.Connection -> ConnId -> IO Bool
deviceConnForgotten db connId =
  not . null <$> (DB.query db "SELECT 1 FROM device_conns WHERE conn_id = ? AND forgotten = 1" (Only connId) :: IO [Only Int])

-- | This device has a sign that the device of this connection is gone (E9vf4; E9v, finding 4; E8, F29 (a)): the user
-- forgot or removed it here (forgotten = 1, the user's confirmation that it is off or wiped, LeaseX's QuarExit), or
-- the connection is deleted (also while its deliveries end: the device said that it left, or this device left).
-- Only then a notice of the lease protocol that the router of the device refuses with AUTH counts as read: a router
-- that lost its store answers AUTH while the device lives.
getDeviceConnGone :: DB.Connection -> ConnId -> IO Bool
getDeviceConnGone db connId =
  not . null
    <$> ( DB.query
            db
            "SELECT 1 FROM device_conns d JOIN connections c ON c.conn_id = d.conn_id WHERE d.conn_id = ? AND (d.forgotten = 1 OR c.deleted = 1 OR c.deleted_at_wait_delivery IS NOT NULL) LIMIT 1"
            (Only connId) ::
            IO [Only Int]
        )

-- | The message is not delivered yet, and did not fail: the router did not accept it.
-- For a notice of the lease protocol to a device (LMForced, LMRemoved) the delivery ends only when the router
-- accepted it or refused it for good because the device deleted its queue, or with the connection: it does not
-- expire (E9f3, leaseNotice in runSmpQueueMsgDelivery).
sndMsgPending :: DB.Connection -> ConnId -> Int64 -> IO Bool
sndMsgPending db connId internalId =
  not . null <$> (DB.query db "SELECT 1 FROM snd_message_deliveries WHERE conn_id = ? AND internal_id = ? AND failed = 0 LIMIT 1" (connId, internalId) :: IO [Only Int])

-- | The delivery of a notice of the lease protocol: Nothing when there is none (the router accepted the notice, or
-- refused it because the queue is deleted, or the connection is deleted), Just False while it waits, Just True
-- when it is marked as failed (the store could not read the message: it is not tried again, and the router did
-- not accept it; E8, F11, Q5).
sndNoticeState :: DB.Connection -> ConnId -> Int64 -> IO (Maybe Bool)
sndNoticeState db connId internalId = state <$> DB.query db "SELECT COALESCE(failed, 0) FROM snd_message_deliveries WHERE conn_id = ? AND internal_id = ?" (connId, internalId)
  where
    state :: [Only Int] -> Maybe Bool
    state rs
      | null rs = Nothing
      | otherwise = Just $ all (\(Only failed) -> failed /= 0) rs

-- | The first message with this content that waits for delivery on the connection to a device, and that was put
-- into the queue after the device confirmed this one (a notice of a forced takeover that was given before: it is
-- not given a second time, E9f3; see l20261227_device_peer_confirmed_msg for the condition).
getSndPendingNotice :: DB.Connection -> ConnId -> AMessage -> IO (Maybe Int64)
getSndPendingNotice db connId aMsg = firstId <$> DB.query db q (connId, aMsg)
  where
    firstId = \case
      Only internalId : _ -> Just internalId
      [] -> Nothing
    q =
      [sql|
        SELECT d.internal_id
        FROM snd_message_deliveries d
        JOIN snd_messages s ON s.conn_id = d.conn_id AND s.internal_id = d.internal_id
        JOIN snd_message_bodies b ON b.snd_message_body_id = s.snd_message_body_id
        JOIN device_conns dc ON dc.conn_id = d.conn_id
        WHERE d.conn_id = ? AND d.failed = 0 AND b.agent_msg = ?
          AND dc.peer_confirmed = 1 AND d.internal_id > dc.peer_confirmed_msg_id
        ORDER BY d.internal_id
        LIMIT 1
      |]

-- | The IDs of the messages with this content that have a delivery on the connection, waiting or failed (the notices
-- of a forced takeover that is cancelled: they are deleted, E9f3).
getUndeliveredMsgIdsWith :: DB.Connection -> ConnId -> AMessage -> IO [Int64]
getUndeliveredMsgIdsWith db connId aMsg =
  map fromOnly
    <$> DB.query
      db
      [sql|
        SELECT DISTINCT d.internal_id
        FROM snd_message_deliveries d
        JOIN snd_messages s ON s.conn_id = d.conn_id AND s.internal_id = d.internal_id
        JOIN snd_message_bodies b ON b.snd_message_body_id = s.snd_message_body_id
        WHERE d.conn_id = ? AND b.agent_msg = ?
        ORDER BY d.internal_id
      |]
      (connId, aMsg)

-- | The messages of the connection that wait to be delivered (not failed), in the order of their delivery, with
-- their bodies as they are stored (an encoded AMessage; none for a message that has its body in its own row).
getPendingSndMsgs :: DB.Connection -> ConnId -> IO [(Int64, Maybe ByteString)]
getPendingSndMsgs db connId =
  DB.query
    db
    [sql|
      SELECT d.internal_id, sb.agent_msg
      FROM snd_message_deliveries d
      JOIN snd_messages s ON s.conn_id = d.conn_id AND s.internal_id = d.internal_id
      LEFT JOIN snd_message_bodies sb ON sb.snd_message_body_id = s.snd_message_body_id
      WHERE d.conn_id = ? AND d.failed = 0
      ORDER BY d.internal_id
    |]
    (Only connId)

-- | The number of the last message of the connection, sent or received (0 for a connection that is not there).
getLastInternalId :: DB.Connection -> ConnId -> IO Int64
getLastInternalId db connId =
  lastId <$> DB.query db "SELECT last_internal_msg_id FROM connections WHERE conn_id = ?" (Only connId)
  where
    lastId = \case
      Only n : _ -> n
      [] -> 0

-- | The messages of the client that the agent of this device took for the connection since the client began to
-- watch it, with a number after this one, in their order (E9d2). For a client that stopped between the call that gave
-- a message to the agent and its own record of it: it sent the message again. The messages table cannot say it:
-- it comes with the connection from another device, with the messages that the other device sent (a client that
-- took one of them for its own message did not send its message at all).
getSndTakenAfter :: DB.Connection -> ConnId -> Int64 -> IO [Int64]
getSndTakenAfter db connId afterId =
  map fromOnly <$> DB.query db "SELECT internal_id FROM lease_snd_taken WHERE conn_id = ? AND internal_id > ? AND internal_id > 0 ORDER BY internal_id" (connId, afterId)

-- | The agent took a message of the client for the connection: recorded when the client watches the connection,
-- in the transaction that stores the message.
setSndTaken :: DB.Connection -> ConnId -> Int64 -> IO ()
setSndTaken db connId internalId =
  DB.execute db "INSERT OR IGNORE INTO lease_snd_taken (conn_id, internal_id) SELECT ?, ? WHERE EXISTS (SELECT 1 FROM lease_snd_taken WHERE conn_id = ? AND internal_id = 0)" (connId, internalId, connId)

-- | The client begins to watch the connection (what was recorded before is forgotten), or stops.
watchSndTaken :: DB.Connection -> ConnId -> Bool -> IO ()
watchSndTaken db connId watch = do
  DB.execute db "DELETE FROM lease_snd_taken WHERE conn_id = ?" (Only connId)
  when watch $ DB.execute db "INSERT INTO lease_snd_taken (conn_id, internal_id) VALUES (?, 0)" (Only connId)

-- | The forced takeovers of this device that did not end (the agent stopped while it waited for its notices): the
-- connection is not held, and its epoch is the last forced epoch, of this device.
getUnfinishedForces :: DB.Connection -> IO [(ConnId, UserId)]
getUnfinishedForces db =
  DB.query_
    db
    [sql|
      SELECT l.conn_id, c.user_id FROM conn_leases l
      JOIN connections c ON c.conn_id = l.conn_id
      JOIN lease_user_devices u ON u.user_id = c.user_id
      WHERE l.holds = 0 AND c.deleted = 0 AND l.epoch_n > 0
        AND l.epoch_n = l.fe_n AND l.epoch_dev = l.fe_dev AND l.epoch_dev = u.device_id
    |]

-- | The connections to the confirmed devices of this user. The devices are the devices of one user (profile):
-- the connections of the other users of this agent have nothing to do with them.
getUserDeviceConnIds :: DB.Connection -> UserId -> IO [ConnId]
getUserDeviceConnIds db userId =
  map fromOnly
    <$> DB.query
      db
      "SELECT d.conn_id FROM device_conns d JOIN connections c ON c.conn_id = d.conn_id WHERE d.lease_version > 0 AND c.deleted = 0 AND c.deleted_at_wait_delivery IS NULL AND c.user_id = ? ORDER BY d.conn_id"
      (Only userId)

-- | The connections to the confirmed devices of the user of this connection.
getConnDeviceConnIds :: DB.Connection -> ConnId -> IO [ConnId]
getConnDeviceConnIds db connId =
  map fromOnly
    <$> DB.query
      db
      [sql|
        SELECT d.conn_id FROM device_conns d JOIN connections c ON c.conn_id = d.conn_id
        WHERE d.lease_version > 0 AND c.deleted = 0 AND c.deleted_at_wait_delivery IS NULL AND c.user_id = (SELECT user_id FROM connections WHERE conn_id = ?)
        ORDER BY d.conn_id
      |]
      (Only connId)

-- | The ID of this device in the lease epochs of this user. The new ID is used when there is none yet.
getOrCreateDeviceId :: DB.Connection -> UserId -> ByteString -> IO ByteString
getOrCreateDeviceId db userId newId =
  DB.query db "SELECT device_id FROM lease_user_devices WHERE user_id = ?" (Only userId) >>= \case
    Only devId : _ -> pure devId
    [] -> DB.execute db "INSERT INTO lease_user_devices (user_id, device_id) VALUES (?, ?)" (userId, newId) $> newId

data ConnLease = ConnLease {holds :: Bool, epoch :: Epoch, fe :: Epoch, fs :: Epoch}
  deriving (Eq, Show)

-- | A connection without a row is held, and was never given or taken.
getConnLease :: DB.Connection -> ConnId -> IO ConnLease
getConnLease db connId =
  lease <$> DB.query db "SELECT holds, epoch_n, epoch_dev, fe_n, fe_dev, fs_n, fs_dev FROM conn_leases WHERE conn_id = ?" (Only connId)
  where
    lease = \case
      (BI holds, en, ed, fen, fed, fsn, fsd) : _ -> ConnLease {holds, epoch = Epoch en ed, fe = Epoch fen fed, fs = Epoch fsn fsd}
      [] -> ConnLease {holds = True, epoch = noEpoch, fe = noEpoch, fs = noEpoch}

setConnLease :: DB.Connection -> ConnId -> ConnLease -> IO ()
setConnLease db connId ConnLease {holds, epoch = Epoch en ed, fe = Epoch fen fed, fs = Epoch fsn fsd} =
  DB.execute
    db
    [sql|
      INSERT INTO conn_leases (conn_id, holds, epoch_n, epoch_dev, fe_n, fe_dev, fs_n, fs_dev) VALUES (?,?,?,?,?,?,?,?)
      ON CONFLICT (conn_id) DO UPDATE SET
        holds = EXCLUDED.holds,
        epoch_n = EXCLUDED.epoch_n, epoch_dev = EXCLUDED.epoch_dev,
        fe_n = EXCLUDED.fe_n, fe_dev = EXCLUDED.fe_dev,
        fs_n = EXCLUDED.fs_n, fs_dev = EXCLUDED.fs_dev
    |]
    (connId, BI holds, en, ed, fen, fed, fsn, fsd)

-- | Records the notice of a forced takeover of a connection that this device does not have (see
-- l20261225_lease_notices): the newest epoch is kept.
setLeaseNotice :: DB.Connection -> UserId -> ConnId -> Epoch -> IO ()
setLeaseNotice db userId connId e = do
  known <- getLeaseNotice db userId connId
  let Epoch en ed = max known e
  DB.execute
    db
    [sql|
      INSERT INTO lease_notices (conn_id, user_id, epoch_n, epoch_dev) VALUES (?,?,?,?)
      ON CONFLICT (conn_id, user_id) DO UPDATE SET epoch_n = EXCLUDED.epoch_n, epoch_dev = EXCLUDED.epoch_dev
    |]
    (connId, userId, en, ed)

-- | The epoch of the newest notice of a forced takeover that was recorded for a connection that this device does
-- not have; noEpoch when there is none.
getLeaseNotice :: DB.Connection -> UserId -> ConnId -> IO Epoch
getLeaseNotice db userId connId =
  notice <$> DB.query db "SELECT epoch_n, epoch_dev FROM lease_notices WHERE conn_id = ? AND user_id = ?" (connId, userId)
  where
    notice = \case
      (en, ed) : _ -> Epoch en ed
      [] -> noEpoch

deleteLeaseNotice :: DB.Connection -> UserId -> ConnId -> IO ()
deleteLeaseNotice db userId connId = DB.execute db "DELETE FROM lease_notices WHERE conn_id = ? AND user_id = ?" (connId, userId)

-- | What a grant of the connection to a device of this user is compared with (acceptGrant): the epoch that this
-- device knows and the start of the chain that it accepts (fs), from the lease of the connection and from a notice
-- of a forced takeover that came before this device had the connection.
-- The notice is the start of a chain, as fs is. When it is newer than fs (a lease that stayed after the connection
-- was deleted here, and the notice came after that), the epoch known is the notice itself, as processForcedNotice
-- sets it for a connection that is there (E9vf1; E8, F28): the epoch of the lease is of an older chain and its
-- counter can be above the counters of the notice's chain, which would refuse every grant of that chain. Otherwise
-- the notice is of the chain of fs or older, and the epoch of the lease is compared with.
getLeaseBounds :: DB.Connection -> UserId -> ConnId -> IO (Epoch, Epoch)
getLeaseBounds db userId connId = do
  ConnLease {epoch, fs} <- getConnLease db connId
  notice <- getLeaseNotice db userId connId
  pure (if notice > fs then notice else max epoch notice, max fs notice)

-- | A grant made: it is written with the change of the holder, and deleted when its last part is sent.
data LeaseGrant = LeaseGrant {connId :: ConnId, toConnId :: ConnId, epoch :: Epoch, fe :: Epoch, snapshot :: ByteString}

createLeaseGrant :: DB.Connection -> LeaseGrant -> IO ()
createLeaseGrant db LeaseGrant {connId, toConnId, epoch = Epoch en ed, fe = Epoch fen fed, snapshot} =
  DB.execute
    db
    "INSERT OR REPLACE INTO lease_grants (conn_id, to_conn_id, epoch_n, epoch_dev, fe_n, fe_dev, snapshot) VALUES (?,?,?,?,?,?,?)"
    (connId, toConnId, en, ed, fen, fed, snapshot)

getLeaseGrants :: DB.Connection -> ConnId -> IO [LeaseGrant]
getLeaseGrants db toConnId =
  map grant <$> DB.query db "SELECT conn_id, epoch_n, epoch_dev, fe_n, fe_dev, snapshot FROM lease_grants WHERE to_conn_id = ? ORDER BY conn_id" (Only toConnId)
  where
    grant (connId, en, ed, fen, fed, snapshot) = LeaseGrant {connId, toConnId, epoch = Epoch en ed, fe = Epoch fen fed, snapshot}

-- | The grant of the connection that is not sent yet (a connection has one grant at most): the device connection
-- that it is for, its epoch and the snapshot.
getLeaseGrant :: DB.Connection -> ConnId -> IO (Maybe (ConnId, Epoch, ByteString))
getLeaseGrant db connId =
  grant <$> DB.query db "SELECT to_conn_id, epoch_n, epoch_dev, snapshot FROM lease_grants WHERE conn_id = ?" (Only connId)
  where
    grant = \case
      (toConnId, en, ed, snapshot) : _ -> Just (toConnId, Epoch en ed, snapshot)
      [] -> Nothing

deleteLeaseGrant :: DB.Connection -> ConnId -> Epoch -> IO ()
deleteLeaseGrant db connId (Epoch en ed) =
  DB.execute db "DELETE FROM lease_grants WHERE conn_id = ? AND epoch_n = ? AND epoch_dev = ?" (connId, en, ed)

-- | Where the parts of a grant are (E9g2).
data LeaseGrantState
  = -- | not in the delivery queue: never put there, or the delivery of the last part failed or expired
    LGUnsent
  | -- | in the delivery queue: the message with the last part waits to be sent
    LGQueued Int64
  | -- | the router accepted the last part
    LGSent
  | -- | there is no such grant (it was sent and deleted, or taken back)
    LGGone
  deriving (Eq, Show)

-- | Read from the store, so that it holds after the agent started again. A message that was sent keeps its row
-- (the row of a sent A_MSG stays for a receipt, until it expires after 21 days) and has no delivery; a message
-- that expired while the queue of the device was full (QUOTA) or that failed otherwise has no row.
getLeaseGrantState :: DB.Connection -> ConnId -> Epoch -> IO LeaseGrantState
getLeaseGrantState db connId (Epoch en ed) =
  DB.query db "SELECT to_conn_id, last_msg_id FROM lease_grants WHERE conn_id = ? AND epoch_n = ? AND epoch_dev = ?" (connId, en, ed) >>= \case
    [] -> pure LGGone
    (_ :: ConnId, Nothing) : _ -> pure LGUnsent
    (toConnId, Just msgId) : _ -> do
      ds :: [Only Int] <- DB.query db "SELECT COALESCE(failed, 0) FROM snd_message_deliveries WHERE conn_id = ? AND internal_id = ?" (toConnId, msgId)
      ms :: [Only Int] <- DB.query db "SELECT 1 FROM messages WHERE conn_id = ? AND internal_id = ? LIMIT 1" (toConnId, msgId)
      pure $
        if null ds
          then if null ms then LGUnsent else LGSent
          else if any ((== 0) . fromOnly) ds then LGQueued msgId else LGUnsent

-- | The message with the last part of the grant, when it was recorded (setLeaseGrantMsg).
getLeaseGrantMsg :: DB.Connection -> ConnId -> Epoch -> IO (Maybe Int64)
getLeaseGrantMsg db connId (Epoch en ed) =
  msg <$> DB.query db "SELECT last_msg_id FROM lease_grants WHERE conn_id = ? AND epoch_n = ? AND epoch_dev = ?" (connId, en, ed)
  where
    msg = \case
      Only (Just msgId) : _ -> Just msgId
      _ -> Nothing

-- | All parts of the grant are in the delivery queue; the message with the last part.
setLeaseGrantMsg :: DB.Connection -> ConnId -> Epoch -> Int64 -> IO ()
setLeaseGrantMsg db connId (Epoch en ed) msgId =
  DB.execute db "UPDATE lease_grants SET last_msg_id = ? WHERE conn_id = ? AND epoch_n = ? AND epoch_dev = ?" (msgId, connId, en, ed)

-- | The message of the device connection was sent: the grant that it carries the last part of is done.
deleteLeaseGrantSent :: DB.Connection -> ConnId -> Int64 -> IO ()
deleteLeaseGrantSent db toConnId msgId =
  DB.execute db "DELETE FROM lease_grants WHERE to_conn_id = ? AND last_msg_id = ?" (toConnId, msgId)

-- | The connections of the user that were given or taken, and whether this device holds them. A connection that
-- is not here was never given or taken: the device that has its record holds it, another device has no record.
getUserConnLeases :: DB.Connection -> UserId -> IO [(ConnId, Bool)]
getUserConnLeases db userId =
  map (\(connId, BI holds) -> (connId, holds)) <$> DB.query db "SELECT l.conn_id, l.holds FROM conn_leases l JOIN connections c ON c.conn_id = l.conn_id WHERE c.user_id = ?" (Only userId)

-- | The connection is a connection to another device of the user, confirmed, and it is not being deleted.
deviceConnLive :: DB.Connection -> ConnId -> IO Bool
deviceConnLive db connId =
  not . null <$> (DB.query db "SELECT 1 FROM connections c JOIN device_conns d ON d.conn_id = c.conn_id WHERE c.conn_id = ? AND c.deleted = 0 AND c.deleted_at_wait_delivery IS NULL AND d.lease_version > 0" (Only connId) :: IO [Only Int])

deleteLeaseGrantTo :: DB.Connection -> ConnId -> ConnId -> IO ()
deleteLeaseGrantTo db connId toConnId =
  DB.execute db "DELETE FROM lease_grants WHERE conn_id = ? AND to_conn_id = ?" (connId, toConnId)

-- | A part of the grant with the epoch, of the chain fe (see l20261230_grant_parts_fe).
saveGrantPart :: DB.Connection -> ConnId -> ConnId -> Epoch -> Epoch -> Int -> ByteString -> IO ()
saveGrantPart db fromConnId connId (Epoch fen fed) (Epoch en ed) partNo part =
  DB.execute
    db
    "INSERT OR REPLACE INTO lease_grant_parts (from_conn_id, conn_id, fe_n, fe_dev, epoch_n, epoch_dev, part_no, part) VALUES (?,?,?,?,?,?,?,?)"
    (fromConnId, connId, fen, fed, en, ed, partNo, part)

-- | The parts of the grant with the epoch, of the chain fe, received so far, in order.
getGrantParts :: DB.Connection -> ConnId -> ConnId -> Epoch -> Epoch -> IO [(Int, ByteString)]
getGrantParts db fromConnId connId (Epoch fen fed) (Epoch en ed) =
  DB.query
    db
    "SELECT part_no, part FROM lease_grant_parts WHERE from_conn_id = ? AND conn_id = ? AND fe_n = ? AND fe_dev = ? AND epoch_n = ? AND epoch_dev = ? ORDER BY part_no"
    (fromConnId, connId, fen, fed, en, ed)

-- | Deletes the parts of this and of earlier grants of the connection from this device.
deleteGrantParts :: DB.Connection -> ConnId -> ConnId -> IO ()
deleteGrantParts db fromConnId connId =
  DB.execute db "DELETE FROM lease_grant_parts WHERE from_conn_id = ? AND conn_id = ?" (fromConnId, connId)

data LeaseLogEvent
  = -- | this device stopped holding: it gave the connection with the epoch
    LLGranted
  | -- | this device holds: it accepted the grant with the epoch
    LLAccepted
  | -- | a complete grant was not accepted
    LLRejected
  | -- | given or taken by the client of the agent, without an epoch
    LLExported
  | LLImported
  | -- | this device holds: it took the connection without the device that had it, with the epoch
    LLForced
  | -- | this device holds and did not give the connection to a device that asked: why (once for the same reasons)
    LLRefused Text
  | -- | this device stopped holding: another device took the connection with the epoch (its notice came)
    LLForcedAway
  | -- | this device started a forced takeover with the epoch: it holds when its notices have aged
    LLForcing
  | -- | this device stopped holding without giving the connection: it left the profile
    LLAbandoned
  | -- | this device holds again, with the epoch: it took back its grant, whose last part no router got (E9g3)
    LLWithdrawn
  | -- | this device holds in the chain of its forced takeover with the epoch, and agreed the keys with the peer once
    -- more: a device that read the notice of the takeover reported a SEND that may reach the router late (R-REPORT)
    LLReported
  | -- | this device stopped holding, or its forced takeover with the epoch stopped: its database was restored or
    -- imported (R-RESTORE, E9vf10)
    LLRestored
  deriving (Eq, Show)

leaseLogEventText :: LeaseLogEvent -> Text
leaseLogEventText = \case
  LLGranted -> "granted"
  LLForced -> "forced"
  LLRefused why -> "refused:" <> why
  LLAccepted -> "accepted"
  LLRejected -> "rejected"
  LLExported -> "exported"
  LLImported -> "imported"
  LLForcedAway -> "forced-away"
  LLForcing -> "forcing"
  LLAbandoned -> "abandoned"
  LLWithdrawn -> "withdrawn"
  LLReported -> "reported"
  LLRestored -> "restored"

leaseLogEvent :: Text -> Maybe LeaseLogEvent
leaseLogEvent = \case
  "granted" -> Just LLGranted
  "forced" -> Just LLForced
  "accepted" -> Just LLAccepted
  "rejected" -> Just LLRejected
  "exported" -> Just LLExported
  "imported" -> Just LLImported
  "forced-away" -> Just LLForcedAway
  "forcing" -> Just LLForcing
  "abandoned" -> Just LLAbandoned
  "withdrawn" -> Just LLWithdrawn
  "reported" -> Just LLReported
  "restored" -> Just LLRestored
  t | "refused:" `T.isPrefixOf` t -> Just $ LLRefused $ T.drop 8 t
  _ -> Nothing

data LeaseLogEntry = LeaseLogEntry {logTs :: UTCTime, logEvent :: LeaseLogEvent, logEpoch :: Epoch}
  deriving (Eq, Show)

createLeaseLog :: DB.Connection -> ConnId -> LeaseLogEvent -> Epoch -> IO ()
createLeaseLog db connId event (Epoch en ed) = do
  ts <- getCurrentTime
  lastEvent <- DB.query db "SELECT log_event FROM lease_log WHERE conn_id = ? ORDER BY lease_log_id DESC LIMIT 1" (Only connId) :: IO [Only Text]
  let again = case event of
        LLRefused _ -> lastEvent == [Only (leaseLogEventText event)]
        _ -> False
  unless again $
    DB.execute
      db
      "INSERT INTO lease_log (log_ts, conn_id, log_event, epoch_n, epoch_dev) VALUES (?,?,?,?,?)"
      (ts, connId, leaseLogEventText event, en, ed)

getLeaseLog :: DB.Connection -> ConnId -> IO [LeaseLogEntry]
getLeaseLog db connId =
  concatMap entry <$> DB.query db "SELECT log_ts, log_event, epoch_n, epoch_dev FROM lease_log WHERE conn_id = ? ORDER BY lease_log_id" (Only connId)
  where
    entry (logTs, event, en, ed) = [LeaseLogEntry {logTs, logEvent, logEpoch = Epoch en ed} | logEvent <- maybe [] (: []) (leaseLogEvent event)]

-- | E9q3: the requests to the other devices since a message of each came (see l20270116_e9q3_request_counts): the
-- device connection, the connection, the time of the last request and the number of the requests.
getLeaseRequestsSent :: DB.Connection -> IO [(ConnId, ConnId, UTCTime, Int)]
getLeaseRequestsSent db = DB.query_ db "SELECT device_conn_id, conn_id, sent_at, sent_count FROM lease_requests_sent"

setLeaseRequestSent :: DB.Connection -> ConnId -> ConnId -> UTCTime -> Int -> IO ()
setLeaseRequestSent db deviceConnId connId ts n =
  DB.execute
    db
    [sql|
      INSERT INTO lease_requests_sent (device_conn_id, conn_id, sent_at, sent_count) VALUES (?, ?, ?, ?)
      ON CONFLICT (device_conn_id, conn_id) DO UPDATE SET sent_at = EXCLUDED.sent_at, sent_count = EXCLUDED.sent_count
    |]
    (deviceConnId, connId, ts, n)

-- | E9q3: the number of the probes to each device since a message of it came (E9v5).
getLeaseRequestProbes :: DB.Connection -> IO [(ConnId, Int)]
getLeaseRequestProbes db = DB.query_ db "SELECT device_conn_id, probes FROM lease_request_probes"

setLeaseRequestProbes :: DB.Connection -> ConnId -> Int -> IO ()
setLeaseRequestProbes db deviceConnId n =
  DB.execute
    db
    [sql|
      INSERT INTO lease_request_probes (device_conn_id, probes) VALUES (?, ?)
      ON CONFLICT (device_conn_id) DO UPDATE SET probes = EXCLUDED.probes
    |]
    (deviceConnId, n)

-- | E9q3: a message of the device came: its requests and probes are not counted any more.
deleteLeaseRequests :: DB.Connection -> ConnId -> IO ()
deleteLeaseRequests db deviceConnId = do
  DB.execute db "DELETE FROM lease_requests_sent WHERE device_conn_id = ?" (Only deviceConnId)
  DB.execute db "DELETE FROM lease_request_probes WHERE device_conn_id = ?" (Only deviceConnId)

-- | R-RESTORE (E9vf10): the file of the agent database, whose identity file and import mark are next to it.
leaseStoreFilePath :: DBStore -> FilePath
leaseStoreFilePath DBStore {dbFilePath} = dbFilePath

leaseIdFile :: FilePath -> FilePath
leaseIdFile = (<> ".lease-id")

leaseRestoredMark :: FilePath -> FilePath
leaseRestoredMark = (<> ".lease-restored")

-- | The chat marks the agent database that it imports (an archive, a migration from another device), before it
-- copies the file, so that a crash in between leaves the mark: the agent then drops every lease that the database
-- holds when it starts (restoreLeasesOnStart). The path is the path of the agent database.
markLeaseStoreRestored :: FilePath -> IO ()
markLeaseStoreRestored f = B.writeFile (leaseRestoredMark f) "imported\n"

leaseStoreMarked :: FilePath -> IO Bool
leaseStoreMarked = doesFileExist . leaseRestoredMark

clearLeaseStoreMarked :: FilePath -> IO ()
clearLeaseStoreMarked f = whenExists (leaseRestoredMark f) removeFile

-- | The IDs in the identity file: none when there is no file. Left when it cannot be read or parsed.
readLeaseIdFile :: FilePath -> IO (Either String [ByteString])
readLeaseIdFile f = do
  let idFile = leaseIdFile f
  exists <- doesFileExist idFile
  if not exists
    then pure $ Right []
    else
      try (B.readFile idFile) >>= \case
        Left (e :: IOException) -> pure $ Left $ show e
        Right s -> pure $ mapM strDecode $ filter (not . B.null) $ B.lines s

-- | Written to a file beside it and renamed: the file has the old IDs or the new ones, never a part.
writeLeaseIdFile :: FilePath -> [ByteString] -> IO ()
writeLeaseIdFile f ids = do
  let idFile = leaseIdFile f
      tmp = idFile <> ".tmp"
  B.writeFile tmp $ B.unlines $ map strEncode ids
  renameFile tmp idFile

whenExists :: FilePath -> (FilePath -> IO ()) -> IO ()
whenExists f action = doesFileExist f >>= \exists -> when exists $ action f

getLeaseDbId :: DB.Connection -> IO (Maybe ByteString)
getLeaseDbId db = fmap fromOnly . listToMaybe' <$> DB.query_ db "SELECT db_id FROM lease_db_identity WHERE db_identity_id = 1"
  where
    listToMaybe' = \case
      r : _ -> Just r
      [] -> Nothing

setLeaseDbId :: DB.Connection -> ByteString -> IO ()
setLeaseDbId db dbId =
  DB.execute
    db
    "INSERT INTO lease_db_identity (db_identity_id, db_id) VALUES (1, ?) ON CONFLICT (db_identity_id) DO UPDATE SET db_id = EXCLUDED.db_id"
    (Only dbId)

-- | The users of the agent that are not deleted.
getLeaseUserIds :: DB.Connection -> IO [UserId]
getLeaseUserIds db = map fromOnly <$> DB.query_ db "SELECT user_id FROM users WHERE deleted = 0"

-- | R-RESTORE: every confirmed device connection is in the quarantine after a restore (rcv_restored = 1), and a
-- message of the device counts as lost (rcv_lost): the fence stays closed until the device sent what it knows of the
-- leases again (LMStateEnd). Returns the device connections.
-- A device that the user forgot (in the backup) does not count in the quarantine (getUserDevicesRcvRestored), and the
-- restore sets no loss for it: the forget is the user's exit for it (as forgetRestoredDevice), and a loss that it had
-- stays. When its removal was not committed, the forget counts as one that made the others wait again (forget_rearmed;
-- E8's re-check, 6 (ii)): their LMStateEnd can predate their own forget of it, so they wait for the state request
-- after its commit too (setDeviceRcvRestoredEnd).
setRestoredDeviceConns :: DB.Connection -> IO [ConnId]
setRestoredDeviceConns db = do
  connIds <-
    map fromOnly
      <$> DB.query_
        db
        "SELECT d.conn_id FROM device_conns d JOIN connections c ON c.conn_id = d.conn_id WHERE d.lease_version > 0 AND c.deleted = 0 AND c.deleted_at_wait_delivery IS NULL"
  forM_ connIds $ \connId ->
    DB.execute
      db
      [sql|
        UPDATE device_conns
        SET rcv_restored = 1,
          rcv_lost = CASE WHEN forgotten = 0 THEN 1 ELSE rcv_lost END,
          forget_rearmed = CASE WHEN forgotten = 1 AND removal_told = 0 THEN 1 ELSE forget_rearmed END
        WHERE conn_id = ?
      |]
      (Only connId)
  pure connIds

-- | The device connections in the quarantine after a restore whose agreement of new keys was not started yet.
getDeviceConnsRestoredResync :: DB.Connection -> IO [ConnId]
getDeviceConnsRestoredResync db = map fromOnly <$> DB.query_ db "SELECT conn_id FROM device_conns WHERE rcv_restored = 1"

-- | 2: the agreement of new keys was started; 0: the device sent what it knows of the leases again (LMStateEnd).
setDeviceRcvRestored :: DB.Connection -> ConnId -> Int -> IO ()
setDeviceRcvRestored db connId v = DB.execute db "UPDATE device_conns SET rcv_restored = ? WHERE conn_id = ? AND rcv_restored > 0" (v, connId)

-- | A confirmed device connection of the user is in the quarantine after a restore. A device that the user forgot
-- (removed, or confirmed as lost) does not count: the user's confirmation is the exit, as LeaseX's QuarExit.
getUserDevicesRcvRestored :: DB.Connection -> UserId -> IO Bool
getUserDevicesRcvRestored db userId =
  not . null
    <$> ( DB.query
            db
            [sql|
              SELECT 1 FROM device_conns d JOIN connections c ON c.conn_id = d.conn_id
              WHERE d.rcv_restored > 0 AND d.forgotten = 0 AND d.lease_version > 0 AND c.deleted = 0 AND c.user_id = ?
              LIMIT 1
            |]
            (Only userId) ::
            IO [Only Int]
        )

-- | E9vf10b: the device connections of the user that keep the quarantine after a restore (getUserDevicesRcvRestored):
-- confirmed, not forgotten and not deleted, and the device did not answer the agreement of new keys with what it
-- knows of the leases (LMStateEnd). For the client, to name the devices that it waits for.
getUserDevicesRestoredWaiting :: DB.Connection -> UserId -> IO [ConnId]
getUserDevicesRestoredWaiting db userId =
  map fromOnly
    <$> DB.query
      db
      [sql|
        SELECT d.conn_id FROM device_conns d JOIN connections c ON c.conn_id = d.conn_id
        WHERE d.rcv_restored > 0 AND d.forgotten = 0 AND d.lease_version > 0 AND c.deleted = 0 AND c.user_id = ?
        ORDER BY d.conn_id
      |]
      (Only userId)

-- | E9vf10c: the user forgot a device that the quarantine after a restore waits for (rcv_restored > 0): the user's
-- confirmation that it is off or wiped is the exit for it (LeaseX's QuarExit), so the loss that the restore set
-- (rcv_lost) does not keep the fence closed any more. A loss of a device that is not in that quarantine stays.
clearDeviceRestoredForgotten :: DB.Connection -> ConnId -> IO ()
clearDeviceRestoredForgotten db connId = DB.execute db "UPDATE device_conns SET rcv_lost = 0, rcv_restored = 0 WHERE conn_id = ? AND rcv_restored > 0" (Only connId)

-- | E9vf10c (E8, research/E8-check-E9vf10-forget.md): the user forgot a device that the restore quarantine waits for.
-- Its flags of the restore are cleared (clearDeviceRestoredForgotten), and every other confirmed device connection of
-- the user that is not forgotten waits again (rcv_restored 3, without rcv_lost: the commit of the removal waits for the
-- full fence): the states that they sent before the forget may predate a grant that the forgotten device made, so the
-- quarantine ends only with their answers to the request after the commit (LMStateDone). In one transaction with the
-- forget. Nothing for a device that the quarantine does not wait for.
forgetRestoredDevice :: DB.Connection -> ConnId -> IO ()
forgetRestoredDevice db connId = do
  waited <- not . null <$> (DB.query db "SELECT 1 FROM device_conns WHERE conn_id = ? AND rcv_restored > 0" (Only connId) :: IO [Only Int])
  when waited $ do
    clearDeviceRestoredForgotten db connId
    DB.execute db "UPDATE device_conns SET forget_rearmed = 1 WHERE conn_id = ?" (Only connId)
    DB.execute
      db
      [sql|
        UPDATE device_conns SET rcv_restored = 3, state_ask = NULL
        WHERE conn_id != ? AND forgotten = 0 AND lease_version > 0
          AND conn_id IN (
            SELECT c.conn_id FROM connections c
            WHERE c.deleted = 0 AND c.user_id = (SELECT user_id FROM connections WHERE conn_id = ?)
          )
      |]
      (connId, connId)

-- | E9vf10c: the device connections of the user that wait for the answer to a state request (rcv_restored 3), with the
-- ID of the request that was made (none yet: Nothing).
getDeviceConnsStateAsk :: DB.Connection -> UserId -> IO [(ConnId, Maybe Int64)]
getDeviceConnsStateAsk db userId =
  DB.query
    db
    [sql|
      SELECT d.conn_id, d.state_ask FROM device_conns d JOIN connections c ON c.conn_id = d.conn_id
      WHERE d.rcv_restored = 3 AND d.forgotten = 0 AND c.deleted = 0 AND c.user_id = ?
      ORDER BY d.conn_id
    |]
    (Only userId)

-- | E9vf10c: the ID of the state request that the client sends to the device now; only its answer counts.
setDeviceStateAsk :: DB.Connection -> ConnId -> Int64 -> IO ()
setDeviceStateAsk db connId askId = DB.execute db "UPDATE device_conns SET state_ask = ? WHERE conn_id = ? AND rcv_restored = 3" (askId, connId)

-- | E9vf10c (E8's re-check, 6 (i)): the client committed the removal of this forgotten device (it told the other
-- devices). Only when its forget made the other devices wait for their state again (forget_rearmed): its loss is
-- cleared, and a message of it that cannot be decrypted is not a loss any more (setDeviceRcvLostUncommitted), as the
-- state requests after the commit cover what it could still have done. Nothing for another device, and nothing for a
-- device that no wait followed: a forgotten device that was lost stays fenced until it is gone (E8, F22 Q2).
-- Every commit is recorded (removal_told; E8's re-check 2, N1).
setDeviceRemovalCommitted :: DB.Connection -> ConnId -> IO ()
setDeviceRemovalCommitted db connId = do
  DB.execute db "UPDATE device_conns SET removal_told = 1 WHERE conn_id = ? AND forgotten = 1" (Only connId)
  DB.execute db "UPDATE device_conns SET removal_committed = 1, rcv_lost = 0 WHERE conn_id = ? AND forgotten = 1 AND forget_rearmed = 1" (Only connId)

-- | E9vf10c (E8's re-check 2, N1): the client says that it committed the removals of these forgotten devices (when it
-- starts: those committed before removal_told existed). Only the record: their losses stay.
setDeviceRemovalsTold :: DB.Connection -> [ConnId] -> IO ()
setDeviceRemovalsTold db = mapM_ $ \connId -> DB.execute db "UPDATE device_conns SET removal_told = 1 WHERE conn_id = ? AND forgotten = 1" (Only connId)

-- | E9vf10c: the user has a forgotten device whose forget made the others wait for their state again and whose removal
-- was not committed (not deleted): the state requests wait for that commit, as an answer before it can predate the
-- other device's forget of it.
getUserStateAskHeld :: DB.Connection -> UserId -> IO Bool
getUserStateAskHeld db userId =
  not . null
    <$> ( DB.query
            db
            [sql|
              SELECT 1 FROM device_conns d JOIN connections c ON c.conn_id = d.conn_id
              WHERE d.forgotten = 1 AND d.forget_rearmed = 1 AND d.removal_told = 0 AND c.deleted = 0 AND c.user_id = ?
              LIMIT 1
            |]
            (Only userId) ::
            IO [Only Int]
        )

-- | E9vf10c: the answer to the state request with this ID ends the wait for the device; another ID does nothing.
clearDeviceStateAsk :: DB.Connection -> ConnId -> Int64 -> IO ()
clearDeviceStateAsk db connId askId = DB.execute db "UPDATE device_conns SET rcv_restored = 0, state_ask = NULL WHERE conn_id = ? AND rcv_restored = 3 AND state_ask = ?" (connId, askId)

-- | LMStateEnd ends the restore quarantine for the device (1, 2), not the wait after a forget (3, E9vf10c). While the
-- user has a forgotten device whose forget made the others wait again and whose removal was not committed
-- (getUserStateAskHeld: forgotten before the backup, E8's re-check, 6 (ii)), the device waits for the state request
-- after that commit instead (3): this LMStateEnd can predate its forget of that device. The commit itself comes only
-- after this (it waits for the fence of the devices, which the loss of this device closes).
setDeviceRcvRestoredEnd :: DB.Connection -> ConnId -> IO ()
setDeviceRcvRestoredEnd db connId =
  DB.execute
    db
    [sql|
      UPDATE device_conns
      SET rcv_restored = CASE
          WHEN EXISTS (
            SELECT 1 FROM device_conns f JOIN connections fc ON fc.conn_id = f.conn_id
            WHERE f.forgotten = 1 AND f.forget_rearmed = 1 AND f.removal_told = 0 AND fc.deleted = 0
              AND fc.user_id = (SELECT user_id FROM connections WHERE conn_id = ?)
          ) THEN 3
          ELSE 0
        END,
        state_ask = NULL
      WHERE conn_id = ? AND rcv_restored IN (1, 2)
    |]
    (connId, connId)

-- | E9vf10c (E8's re-check, 4): one of these device connections waits for the answer to a state request (rcv_restored 3,
-- not forgotten): the lease fence of a connection of the user is closed for sending (leaseFenceOpen), as LeaseX's
-- quarantined device does not transmit. Not the fence of the devices: the commit of the removal waits for that one.
getDevicesStateWait :: DB.Connection -> [ConnId] -> IO Bool
getDevicesStateWait db = fmap or . mapM waits
  where
    waits connId = not . null <$> (DB.query db "SELECT 1 FROM device_conns WHERE conn_id = ? AND rcv_restored = 3 AND forgotten = 0" (Only connId) :: IO [Only Int])

-- | E9vf10c (E8's re-check, 2): this device has forgotten each of these device connections, or they are deleted or gone:
-- the state that it sends now is built after its forget of them (sendDeviceLeaseState). In the transaction that reads
-- the state: a grant that the agent accepts from such a device commits before it (and is in the state) or is dropped
-- (acceptGrant checks the forget in its own transaction).
getDeviceConnsLeft :: DB.Connection -> [ConnId] -> IO Bool
getDeviceConnsLeft db = fmap and . mapM left
  where
    left connId =
      null
        <$> ( DB.query
                db
                [sql|
                  SELECT 1 FROM device_conns d JOIN connections c ON c.conn_id = d.conn_id
                  WHERE d.conn_id = ? AND d.forgotten = 0 AND c.deleted = 0
                |]
                (Only connId) ::
                IO [Only Int]
            )

-- | E9vf10c: a message of the device was lost here, unless the removal of the forgotten device was committed.
setDeviceRcvLostUncommitted :: DB.Connection -> ConnId -> IO ()
setDeviceRcvLostUncommitted db connId = DB.execute db "UPDATE device_conns SET rcv_lost = 1 WHERE conn_id = ? AND removal_committed = 0" (Only connId)
