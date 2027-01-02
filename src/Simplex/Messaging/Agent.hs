{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE CPP #-}
{-# LANGUAGE ConstraintKinds #-}
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE KindSignatures #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE NamedFieldPuns #-}
{-# LANGUAGE OverloadedLists #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE PatternSynonyms #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TemplateHaskell #-}
{-# LANGUAGE TupleSections #-}
{-# LANGUAGE TypeApplications #-}
{-# OPTIONS_GHC -fno-warn-ambiguous-fields #-}

-- |
-- Module      : Simplex.Messaging.Agent
-- Copyright   : (c) simplex.chat
-- License     : AGPL-3
--
-- Maintainer  : chat@simplex.chat
-- Stability   : experimental
-- Portability : non-portable
--
-- This module defines SMP protocol agent with SQLite persistence.
--
-- See https://github.com/simplex-chat/simplexmq/blob/master/protocol/agent-protocol.md
module Simplex.Messaging.Agent
  ( -- * SMP agent functional API
    AgentClient (..),
    AE,
    SubscriptionsInfo (..),
    MsgReq,
    ValueOrRef (..),
    vrValue,
    getSMPAgentClient,
    getSMPAgentClient_,
    disconnectAgentClient,
    disposeAgentClient,
    resumeAgentClient,
    withConnLock,
    withInvLock,
    createUser,
    deleteUser,
    setUserService,
    connRequestAgentVersion,
    prepareConnectionToCreate,
    createConnectionAsync,
    setConnShortLinkAsync,
    getConnShortLinkAsync,
    joinConnectionAsync,
    allowConnectionAsync,
    acceptContactAsync,
    ackMessageAsync,
    switchConnectionAsync,
    deleteConnectionAsync,
    deleteConnectionsAsync,
    createConnection,
    prepareConnectionLink,
    createConnectionForLink,
    prepareInvitationLink,
    createInvitationForLink,
    setConnShortLink,
    prepareConnShortLink,
    deleteConnShortLink,
    getConnShortLink,
    resolveSimplexName,
    getConnLinkPrivKey,
    deleteLocalInvShortLink,
    changeConnectionUser,
    prepareConnectionToJoin,
    prepareConnectionToAccept,
    joinConnection,
    allowConnection,
    acceptContact,
    rejectContact,
    rejectContactAsync,
    deleteRequestInvitation,
    sendServiceRequest,
    sendServiceRequestAsync,
    sendServiceReply,
    sendServiceReplyAsync,
    rejectServiceRequest,
    rejectServiceRequestAsync,
    DatabaseDiff (..),
    compareConnections,
    syncConnections,
    subscribeConnection,
    subscribeConnections,
    subscribeAllConnections,
    getConnectionMessages,
    getNotificationConns,
    resubscribeConnection,
    resubscribeConnections,
    subscribeClientServices,
    sendMessage,
    sendMessages,
    sendMessagesB,
    ackMessage,
    getConnectionQueueInfo,
    switchConnection,
    abortConnectionSwitch,
    synchronizeRatchet,
#if !defined(dbPostgres)
    exportConnection,
    importConnection,
    prepareDeviceConnection,
    setDeviceConnection,
    sendDeviceMessage,
    requestConnection,
    takeConnectionForced,
    forgetDeviceConnection,
    setLeaseUserLeft,
    sendDeviceRemoved,
    getConnsGrantedTo,
    abandonConnections,
    connectionLeases,
    restoredDeviceConnections,
    askDevicesLeaseState,
    sendDeviceLeaseState,
    markDeviceRemovalsTold,
    getSentMsgIdsAfter,
    watchSentMsgs,
    releaseConnections,
    keepConnection,
    connectionHasWork,
    resumeLeaseGrants,
#endif
    suspendConnection,
    deleteConnection,
    deleteConnections,
    getConnectionServers,
    getConnectionVerifyCodes,
    getConnectionsVerifyCodes,
    setProtocolServers,
    setUserEntitlement,
    checkUserServers,
    testProtocolServer,
    setNtfServers,
    setNetworkConfig,
    setUserNetworkInfo,
    reconnectAllServers,
    reconnectSMPServer,
    registerNtfToken,
    verifyNtfToken,
    checkNtfToken,
    deleteNtfToken,
    getNtfToken,
    getNtfTokenData,
    toggleConnectionNtfs,
    xftpStartWorkers,
    xftpStartSndWorkers,
    xftpReceiveFile,
    xftpPrepareReceiveFile,
    xftpStartReceiveFile,
    xftpDeleteRcvFile,
    xftpDeleteRcvFiles,
    xftpSendFile,
    xftpSendDescription,
    xftpPrepareSendFile,
    xftpPrepareSendDescription,
    xftpStartSendFile,
    xftpDeleteSndFileInternal,
    xftpDeleteSndFilesInternal,
    xftpDeleteSndFileRemote,
    xftpDeleteSndFilesRemote,
    xftpGetCompleteSndFiles,
    xftpGetSndFileDone,
    rcNewHostPairing,
    rcConnectHost,
    rcConnectCtrl,
    rcDiscoverCtrl,
    getAgentSubsTotal,
    getAgentServersSummary,
    resetAgentServersStats,
    foregroundAgent,
    suspendAgent,
    execAgentStoreSQL,
    getAgentMigrations,
    debugAgentLocks,
    getAgentSubscriptions,
    logConnection,
    -- for tests
    withAgentEnv,
  )
where

import Control.Applicative ((<|>))
import Control.Concurrent.STM (retry)
import Control.Logger.Simple
import Control.Monad
import Control.Monad.Except
import Control.Monad.Reader
import Control.Monad.Trans.Except
import Crypto.Random (ChaChaDRG)
import Data.Aeson (FromJSON (..), ToJSON (..))
import qualified Data.Aeson as J
import qualified Data.Aeson.TH as JQ
import Data.Bifunctor (bimap, first)
import Data.ByteString.Char8 (ByteString)
import qualified Data.ByteString.Char8 as B
import Data.Composition
import Data.Either (fromRight, isRight, partitionEithers, rights)
import Data.Foldable (foldl', toList)
import Data.Functor (($>))
import Data.Functor.Identity
import Data.Int (Int64)
import Data.IntMap.Strict (IntMap)
import qualified Data.IntMap.Strict as IM
import Data.List (find, partition, sortOn)
import Data.List.NonEmpty (NonEmpty (..))
import qualified Data.List.NonEmpty as L
import Data.Map.Strict (Map)
import qualified Data.Map.Strict as M
import Data.Maybe (catMaybes, fromMaybe, isJust, isNothing, mapMaybe)
import Data.Set (Set)
import qualified Data.Set as S
import Data.Text (Text)
import qualified Data.Text as T
import Data.Time.Clock
import Data.Time.Clock.System (systemToUTCTime)
import Data.Traversable (mapAccumL)
import Data.Word (Word16, Word32)
import Simplex.FileTransfer.Agent (closeXFTPAgent, deleteSndFileInternal, deleteSndFileRemote, deleteSndFilesInternal, deleteSndFilesRemote, startXFTPSndWorkers, startXFTPWorkers, toFSFilePath, xftpDeleteRcvFile', xftpDeleteRcvFiles', xftpGetCompleteSndFiles', xftpGetSndFileDone', xftpPrepareReceiveFile', xftpPrepareSendDescription', xftpPrepareSendFile', xftpReceiveFile', xftpSendDescription', xftpSendFile', xftpStartReceiveFile', xftpStartSendFile')
import Simplex.FileTransfer.Description (ValidFileDescription)
import Simplex.FileTransfer.Protocol (FileParty (..))
import Simplex.FileTransfer.Types (RcvFileId, SndFileId)
import Simplex.FileTransfer.Util (removePath)
import Simplex.Messaging.Agent.Client
import Simplex.Messaging.Agent.Env.SQLite
import Simplex.Messaging.Agent.Lock (withLock, withLock')
import Simplex.Messaging.Agent.NtfSubSupervisor
import Simplex.Messaging.Agent.Protocol
import Simplex.Messaging.Agent.RetryInterval
import Simplex.Messaging.Agent.Stats
import Simplex.Messaging.Agent.Store
import Simplex.Messaging.Agent.Store.AgentStore
import Simplex.Messaging.Agent.Store.Common (DBStore)
import Simplex.Messaging.Agent.Lease.Clock (FenceConfig (..), fenceClockTolerance, fenceElapsed, fenceSendDeadline, getFenceTime)
import Simplex.Messaging.Agent.Lease.Protocol
#if !defined(dbPostgres)
import Simplex.Messaging.Agent.Store.SQLite.Lease
import Simplex.Messaging.Agent.Store.SQLite.Snapshot (ConnSnapshot (..), dropConnRatchet, exportConnSnapshot, importConnSnapshot)
#endif
import qualified Simplex.Messaging.Agent.Store.DB as DB
import Simplex.Messaging.Agent.Store.Entity
import Simplex.Messaging.Agent.Store.Interface (closeDBStore, execSQL, getCurrentMigrations)
import Simplex.Messaging.Agent.Store.Shared (UpMigration (..), upMigration)
import Simplex.Messaging.Server.Information (ServerPublicInfo)
import qualified Simplex.Messaging.Agent.TSessionSubs as SS
import Simplex.Messaging.Client (NetworkRequestMode (..), ProtocolClientError (..), SMPClientError, ServerTransmission (..), ServerTransmissionBatch, TransportSessionMode (..), nonBlockingWriteTBQueue, smpErrorClientNotice, temporaryClientError, unexpectedResponse)
import qualified Simplex.Messaging.Crypto as C
import Simplex.Messaging.Crypto.Entitlement (EntitlementCredential)
import Simplex.Messaging.Crypto.File (CryptoFile, CryptoFileArgs)
import Simplex.Messaging.Crypto.Ratchet (PQEncryption, PQSupport (..), pattern PQEncOff, pattern PQEncOn, pattern PQSupportOff, pattern PQSupportOn)
import qualified Simplex.Messaging.Crypto.Ratchet as CR
import qualified Simplex.Messaging.Crypto.ShortLink as SL
import Simplex.Messaging.Encoding
import Simplex.Messaging.Encoding.String
import Simplex.Messaging.Notifications.Protocol (DeviceToken, NtfRegCode (NtfRegCode), NtfTknStatus (..), NtfTokenId, PNMessageData (..), pnMessagesP)
import Simplex.Messaging.Notifications.Types
import Simplex.Messaging.Parsers (defaultJSON, parse)
import Simplex.Messaging.Protocol
  ( BrokerMsg,
    Cmd (..),
    ErrorType (AUTH),
    MsgBody,
    MsgFlags (..),
    NameResponse,
    NtfServer,
    ProtoServerWithAuth (..),
    ProtocolServer (..),
    ProtocolType (..),
    ProtocolTypeI (..),
    QueueLinkData,
    QueueMode (..),
    SMPMsgMeta,
    SParty (..),
    SProtocolType (..),
    ServiceSub (..),
    ServiceSubError (..),
    ServiceSubResult (..),
    SndPublicAuthKey,
    SubscriptionMode (..),
    UserProtocol,
    VersionSMPC,
    senderCanSecure,
  )
import qualified Simplex.Messaging.Protocol as SMP
import Simplex.Messaging.ServiceScheme (ServiceScheme (..))
import Simplex.Messaging.SystemTime
import qualified Simplex.Messaging.TMap as TM
import Simplex.Messaging.Transport (SMPVersion, THClientService' (..), THandleAuth (..), THandleParams (..))
import Simplex.Messaging.Util
import Simplex.Messaging.Version
import Simplex.RemoteControl.Client
import Simplex.RemoteControl.Invitation
import Simplex.RemoteControl.Types
import System.Mem.Weak (deRefWeak)
import UnliftIO.Async (mapConcurrently)
import UnliftIO.Concurrent (forkFinally, forkIO, killThread, mkWeakThreadId, threadDelay)
import qualified UnliftIO.Exception as E
import UnliftIO.STM

-- import GHC.Conc (unsafeIOToSTM)

type AE a = ExceptT AgentErrorType IO a

-- | Creates an SMP agent client instance
getSMPAgentClient :: AgentConfig -> InitialAgentServers -> DBStore -> Bool -> AE AgentClient
getSMPAgentClient = getSMPAgentClient_ 1
{-# INLINE getSMPAgentClient #-}

getSMPAgentClient_ :: Int -> AgentConfig -> InitialAgentServers -> DBStore -> Bool -> AE AgentClient
getSMPAgentClient_ clientId cfg initServers@InitialAgentServers {smp, xftp, netCfg, useServices, presetServers} store backgroundMode = do
  -- This error should be prevented in the app
  when (any id useServices && sessionMode netCfg == TSMEntity) $ throwE $ CMD PROHIBITED "newAgentClient"
  liftIO $ newSMPAgentEnv cfg store >>= runReaderT runAgent
  where
    runAgent = do
      liftIO $ checkServers "SMP" smp >> checkServers "XFTP" xftp
      currentTs <- liftIO getCurrentTime
      notices <- liftIO $ withTransaction store (`getClientNotices` presetServers) `catchOwn'` \_ -> pure []
      c@AgentClient {acThread} <- liftIO . newAgentClient clientId initServers currentTs notices =<< ask
      -- R-RESTORE (E9vf10): before anything else of the leases, and before any delivery worker starts. Not in the
      -- background mode (iOS NSE): it shares the database with the app, and two processes changing the identity at
      -- once would find each other's change a restore.
      unless backgroundMode $ restoreLeasesOnStart c
      liftIO $ loadLeaseRequests store c
      -- before any delivery worker starts (R-REPORT, E9vf3b)
      liftIO $ markStartSendsDirty store
      t <- runAgentThreads c `forkFinally` const (liftIO $ disconnectAgentClient c)
      atomically . writeTVar acThread . Just =<< mkWeakThreadId t
      pure c
    checkServers protocol srvs =
      forM_ (M.assocs srvs) $ \(userId, srvs') -> checkUserServers ("getSMPAgentClient " <> protocol <> " " <> tshow userId) srvs'
    runAgentThreads c
      | backgroundMode = raceAny_ [run c "subscriber" $ subscriber c, run c "leaseNotifier" $ leaseNotifier c]
      | otherwise = do
          restoreServersStats c
          raceAny_
            [ run c "subscriber" $ subscriber c,
              run c "runNtfSupervisor" $ runNtfSupervisor c,
              run c "cleanupManager" $ cleanupManager c,
              run c "leaseFenceMonitor" $ leaseFenceMonitor c,
              run c "leaseNotifier" $ leaseNotifier c,
              run c "logServersStats" $ logServersStats c
            ]
            `E.finally` saveServersStats c
    run AgentClient {subQ, acThread} name a =
      a `E.catchAny` \e -> whenM (isJust <$> readTVarIO acThread) $ do
        logError $ "Agent thread " <> name <> " crashed: " <> tshow e
        atomically $ writeTBQueue subQ ("", "", AEvt SAEConn $ ERR $ CRITICAL True $ show e)

logServersStats :: AgentClient -> AM' ()
logServersStats c = do
  delay <- asks (initialLogStatsDelay . config)
  liftIO $ threadDelay' delay
  int <- asks (logStatsInterval . config)
  forever $ do
    liftIO $ waitUntilActive c
    saveServersStats c
    liftIO $ threadDelay' int

saveServersStats :: AgentClient -> AM' ()
saveServersStats c@AgentClient {subQ, smpServersStats, xftpServersStats, ntfServersStats} = do
  sss <- mapM (liftIO . getAgentSMPServerStats) =<< readTVarIO smpServersStats
  xss <- mapM (liftIO . getAgentXFTPServerStats) =<< readTVarIO xftpServersStats
  nss <- mapM (liftIO . getAgentNtfServerStats) =<< readTVarIO ntfServersStats
  let stats = AgentPersistedServerStats {smpServersStats = sss, xftpServersStats = xss, ntfServersStats = OptionalMap nss}
  tryAllErrors' (withStore' c (`updateServersStats` stats)) >>= \case
    Left e -> atomically $ writeTBQueue subQ ("", "", AEvt SAEConn $ ERR $ INTERNAL $ show e)
    Right () -> pure ()

restoreServersStats :: AgentClient -> AM' ()
restoreServersStats c@AgentClient {smpServersStats, xftpServersStats, ntfServersStats, srvStatsStartedAt} = do
  tryAllErrors' (withStore c getServersStats) >>= \case
    Left e -> atomically $ writeTBQueue (subQ c) ("", "", AEvt SAEConn $ ERR $ INTERNAL $ show e)
    Right (startedAt, Nothing) -> atomically $ writeTVar srvStatsStartedAt startedAt
    Right (startedAt, Just AgentPersistedServerStats {smpServersStats = sss, xftpServersStats = xss, ntfServersStats = OptionalMap nss}) -> do
      atomically $ writeTVar srvStatsStartedAt startedAt
      atomically . writeTVar smpServersStats =<< mapM (atomically . newAgentSMPServerStats') sss
      atomically . writeTVar xftpServersStats =<< mapM (atomically . newAgentXFTPServerStats') xss
      atomically . writeTVar ntfServersStats =<< mapM (atomically . newAgentNtfServerStats') nss

disconnectAgentClient :: AgentClient -> IO ()
disconnectAgentClient c@AgentClient {agentEnv = Env {ntfSupervisor = ns, xftpAgent = xa}} = do
  closeAgentClient c
  closeNtfSupervisor ns
  closeXFTPAgent xa
  logConnection c False

-- only used in the tests
disposeAgentClient :: AgentClient -> IO ()
disposeAgentClient c@AgentClient {acThread, agentEnv = Env {store}} = do
  t_ <- atomically (swapTVar acThread Nothing) $>>= (liftIO . deRefWeak)
  disconnectAgentClient c
  mapM_ killThread t_
  liftIO $ closeDBStore store

resumeAgentClient :: AgentClient -> IO ()
resumeAgentClient c = atomically $ writeTVar (active c) True
{-# INLINE resumeAgentClient #-}

createUser :: AgentClient -> Bool -> NonEmpty (ServerCfg 'PSMP) -> NonEmpty (ServerCfg 'PXFTP) -> AE UserId
createUser c = withAgentEnv c .:. createUser' c
{-# INLINE createUser #-}

-- | Delete user record optionally deleting all user's connections on SMP servers
deleteUser :: AgentClient -> UserId -> Bool -> AE ()
deleteUser c = withAgentEnv c .: deleteUser' c
{-# INLINE deleteUser #-}

-- | Enable using service certificate for this user
setUserService :: AgentClient -> UserId -> Bool -> AE ()
setUserService c = withAgentEnv c .: setUserService' c
{-# INLINE setUserService #-}

-- | Create SMP agent connection without queue (to be used with createConnectionAsync).
prepareConnectionToCreate :: AgentClient -> UserId -> Bool -> SConnectionMode c -> PQSupport -> AE ConnId
prepareConnectionToCreate c userId enableNtfs = withAgentEnv c .: newConnNoQueues c userId enableNtfs
{-# INLINE prepareConnectionToCreate #-}

-- | Enqueue NEW command for a prepared connection.
createConnectionAsync :: ConnectionModeI c => AgentClient -> ACorrId -> ConnId -> Bool -> SConnectionMode c -> CR.InitialKeys -> UseRatchetKeys -> SubscriptionMode -> AE ()
createConnectionAsync c aCorrId connId enableNtfs = withAgentEnv c .:: newConnAsync c aCorrId connId enableNtfs
{-# INLINE createConnectionAsync #-}

-- | Create or update user's contact connection short link (LSET command) asynchronously, no synchronous response
setConnShortLinkAsync :: AgentClient -> ACorrId -> ConnId -> UserConnLinkData 'CMContact -> Maybe CRClientData -> AE ()
setConnShortLinkAsync c = withAgentEnv c .:: setConnShortLinkAsync' c
{-# INLINE setConnShortLinkAsync #-}

-- | Get and verify data from short link (LGET/LKEY command) asynchronously, synchronous response is new/passed connection id
getConnShortLinkAsync :: AgentClient -> UserId -> ACorrId -> Maybe ConnId -> ConnShortLink 'CMContact -> AE ConnId
getConnShortLinkAsync c = withAgentEnv c .:: getConnShortLinkAsync' c
{-# INLINE getConnShortLinkAsync #-}

-- | Enqueue JOIN command for a prepared connection.
joinConnectionAsync :: AgentClient -> ACorrId -> Bool -> ConnId -> Bool -> ConnectionRequestUri c -> ConnInfo -> PQSupport -> SubscriptionMode -> AE ()
joinConnectionAsync c aCorrId updateConn connId enableNtfs = withAgentEnv c .:: joinConnAsync c aCorrId updateConn connId enableNtfs
{-# INLINE joinConnectionAsync #-}

-- | Allow connection to continue after CONF notification (LET command), no synchronous response
allowConnectionAsync :: AgentClient -> ACorrId -> ConnId -> ConfirmationId -> ConnInfo -> AE ()
allowConnectionAsync c = withAgentEnv c .:: allowConnectionAsync' c
{-# INLINE allowConnectionAsync #-}

-- | Accept contact after REQ notification (ACPT command) asynchronously, for a prepared connection.
acceptContactAsync :: AgentClient -> ACorrId -> ConnId -> Bool -> ConfirmationId -> ConnInfo -> PQSupport -> SubscriptionMode -> AE ()
acceptContactAsync c aCorrId connId enableNtfs = withAgentEnv c .:: acceptContactAsync' c aCorrId connId enableNtfs
{-# INLINE acceptContactAsync #-}

-- | Acknowledge message (ACK command) asynchronously, no synchronous response
ackMessageAsync :: AgentClient -> ACorrId -> ConnId -> AgentMsgId -> Maybe MsgReceiptInfo -> AE ()
ackMessageAsync c = withAgentEnv c .:: ackMessageAsync' c
{-# INLINE ackMessageAsync #-}

-- | Switch connection to the new receive queue
switchConnectionAsync :: AgentClient -> ACorrId -> ConnId -> AE ConnectionStats
switchConnectionAsync c = withAgentEnv c .: switchConnectionAsync' c
{-# INLINE switchConnectionAsync #-}

-- | Delete SMP agent connection (DEL command) asynchronously, no synchronous response
deleteConnectionAsync :: AgentClient -> Bool -> ConnId -> AE ()
deleteConnectionAsync c waitDelivery = withAgentEnv c . deleteConnectionAsync' c waitDelivery
{-# INLINE deleteConnectionAsync #-}

-- | Delete SMP agent connections using batch commands asynchronously, no synchronous response
deleteConnectionsAsync :: AgentClient -> Bool -> [ConnId] -> AE ()
deleteConnectionsAsync c waitDelivery = withAgentEnv c . deleteConnectionsAsync' c waitDelivery
{-# INLINE deleteConnectionsAsync #-}

-- | Create SMP agent connection (NEW command)
createConnection :: ConnectionModeI c => AgentClient -> NetworkRequestMode -> UserId -> Bool -> Bool -> SConnectionMode c -> Maybe (UserConnLinkData c) -> Maybe CRClientData -> CR.InitialKeys -> UseRatchetKeys -> SubscriptionMode -> AE (ConnId, CreatedConnLink c)
createConnection c nm userId enableNtfs checkNotices = withAgentEnv c .::: newConn c nm userId enableNtfs checkNotices
{-# INLINE createConnection #-}

-- | Prepare connection link for contact mode (no network call).
-- Caller provides root signing key pair and link entity ID.
-- Returns the created link and internal params.
-- The link address is fully determined at this point.
prepareConnectionLink :: AgentClient -> UserId -> C.KeyPairEd25519 -> ByteString -> Bool -> Maybe CRClientData -> CR.InitialKeys -> UseRatchetKeys -> Maybe SMPServerWithAuth -> AE (CreatedConnLink 'CMContact, PreparedLinkParams (Maybe (RatchetKeyId, CR.RcvE2EPrivRatchetParams 'C.X448)))
prepareConnectionLink c userId rootKey linkEntityId checkNotices clientData pqInitKeys useDR srv_ =
  withAgentEnv c $ prepareConnectionLink' c userId rootKey linkEntityId checkNotices clientData pqInitKeys useDR srv_
{-# INLINE prepareConnectionLink #-}

-- | Create connection for prepared link (single network call).
-- Validates that server response matches the prepared link.
createConnectionForLink :: AgentClient -> NetworkRequestMode -> UserId -> Bool -> CreatedConnLink 'CMContact -> PreparedLinkParams (Maybe (RatchetKeyId, CR.RcvE2EPrivRatchetParams 'C.X448)) -> UserConnLinkData 'CMContact -> SubscriptionMode -> AE ConnId
createConnectionForLink c nm userId enableNtfs = withAgentEnv c .:: createConnectionForLink' c nm userId enableNtfs
{-# INLINE createConnectionForLink #-}

-- | Prepare one-time invitation link (no network call).
-- Returns the invitation and internal params with the link key.
-- The link ID is assigned by the server when the connection is created.
prepareInvitationLink :: AgentClient -> UserId -> CR.InitialKeys -> Maybe SMPServerWithAuth -> AE (ConnectionRequestUri 'CMInvitation, PreparedLinkParams (CR.RcvE2EPrivRatchetParams 'C.X448))
prepareInvitationLink c userId pqInitKeys srv_ = withAgentEnv c $ prepareInvitationLink' c userId pqInitKeys srv_
{-# INLINE prepareInvitationLink #-}

-- | Create connection for prepared invitation link (single network call).
-- Returns the created link with the link ID assigned by the server.
createInvitationForLink :: AgentClient -> NetworkRequestMode -> UserId -> Bool -> ConnectionRequestUri 'CMInvitation -> PreparedLinkParams (CR.RcvE2EPrivRatchetParams 'C.X448) -> UserConnLinkData 'CMInvitation -> SubscriptionMode -> AE (ConnId, CreatedConnLink 'CMInvitation)
createInvitationForLink c nm userId enableNtfs = withAgentEnv c .:: createInvitationForLink' c nm userId enableNtfs
{-# INLINE createInvitationForLink #-}

-- | Create or update user's contact connection short link
setConnShortLink :: AgentClient -> NetworkRequestMode -> ConnId -> SConnectionMode c -> UserConnLinkData c -> Maybe CRClientData -> NewRatchetKeys -> Maybe CR.InitialKeys -> AE (ConnShortLink c)
setConnShortLink c = withAgentEnv c .:::. setConnShortLink' c
{-# INLINE setConnShortLink #-}

prepareConnShortLink :: AgentClient -> ConnId -> Maybe CRClientData -> AE (ConnShortLink 'CMContact)
prepareConnShortLink c = withAgentEnv c .: prepareConnShortLink' c
{-# INLINE prepareConnShortLink #-}

deleteConnShortLink :: AgentClient -> NetworkRequestMode -> ConnId -> SConnectionMode c -> AE ()
deleteConnShortLink c = withAgentEnv c .:. deleteConnShortLink' c
{-# INLINE deleteConnShortLink #-}

-- | Get and verify data from short link. For 1-time invitations it preserves the key to allow retries
getConnShortLink :: AgentClient -> NetworkRequestMode -> UserId -> ConnShortLink c -> AE (FixedLinkData c, ConnLinkData c, ConnectionRequestUri c)
getConnShortLink c = withAgentEnv c .:. getConnShortLink' c
{-# INLINE getConnShortLink #-}

-- | Resolve a SimpleX name (PFWD RSLV). The agent owns server selection: it
-- picks a names-capable server (ServerRoles.names) from the user's nameSrvs, so
-- chat clients just pass the parsed domain.
resolveSimplexName :: AgentClient -> NetworkRequestMode -> UserId -> SimplexDomain -> AE NameResponse
resolveSimplexName c nm userId domain = withAgentEnv c $ resolveSimplexName' c nm userId domain
{-# INLINE resolveSimplexName #-}

getConnLinkPrivKey :: AgentClient -> ConnId -> AE (Maybe C.PrivateKeyEd25519)
getConnLinkPrivKey c = withAgentEnv c . getConnLinkPrivKey' c
{-# INLINE getConnLinkPrivKey #-}

-- | This irreversibly deletes short link data, and it won't be retrievable again
deleteLocalInvShortLink :: AgentClient -> ConnShortLink 'CMInvitation -> AE ()
deleteLocalInvShortLink c = withAgentEnv c . deleteLocalInvShortLink' c
{-# INLINE deleteLocalInvShortLink #-}

-- | Changes the user id associated with a connection
changeConnectionUser :: AgentClient -> UserId -> ConnId -> UserId -> AE ()
changeConnectionUser c oldUserId connId newUserId = withAgentEnv c $ changeConnectionUser' c oldUserId connId newUserId
{-# INLINE changeConnectionUser #-}

-- | Create SMP agent connection without queue (to be joined with joinConnection passing connection ID).
-- This method is required to prevent race condition when confirmation from peer is received before
-- the caller of joinConnection saves connection ID to the database.
-- Instead of it we could send confirmation asynchronously, but then it would be harder to report
-- "link deleted" (SMP AUTH) interactively, so this approach is simpler overall.
prepareConnectionToJoin :: AgentClient -> UserId -> Bool -> ConnectionRequestUri c -> PQSupport -> AE (ConnId, ContactRequestBinding)
prepareConnectionToJoin c userId enableNtfs = withAgentEnv c .: newConnToJoin c userId "" enableNtfs Nothing
{-# INLINE prepareConnectionToJoin #-}

-- | Create SMP agent connection without queue (to be joined with acceptContact passing invitation ID).
prepareConnectionToAccept :: AgentClient -> UserId -> Bool -> InvitationId -> PQSupport -> AE (ConnId, ContactRequestBinding)
prepareConnectionToAccept c userId enableNtfs = withAgentEnv c .: newConnToAccept c userId "" enableNtfs
{-# INLINE prepareConnectionToAccept #-}

-- | Join SMP agent connection (JOIN command).
joinConnection :: AgentClient -> NetworkRequestMode -> UserId -> ConnId -> Bool -> ConnectionRequestUri c -> ConnInfo -> PQSupport -> SubscriptionMode -> AE SndQueueSecured
joinConnection c nm userId connId enableNtfs = withAgentEnv c .:: joinConn c nm userId connId enableNtfs
{-# INLINE joinConnection #-}

-- | Allow connection to continue after CONF notification (LET command)
allowConnection :: AgentClient -> ConnId -> ConfirmationId -> ConnInfo -> AE ()
allowConnection c = withAgentEnv c .:. allowConnection' c Nothing
{-# INLINE allowConnection #-}

-- | Accept contact after REQ notification (ACPT command)
acceptContact :: AgentClient -> NetworkRequestMode -> UserId -> ConnId -> Bool -> ConfirmationId -> ConnInfo -> PQSupport -> SubscriptionMode -> AE SndQueueSecured
acceptContact c userId connId enableNtfs = withAgentEnv c .::. acceptContact' c userId connId enableNtfs
{-# INLINE acceptContact #-}

-- | Reject contact (RJCT command)
rejectContact :: AgentClient -> NetworkRequestMode -> UserId -> ConfirmationId -> Maybe ByteString -> AE ()
rejectContact c = withAgentEnv c .:: rejectContact' c
{-# INLINE rejectContact #-}

rejectContactAsync :: AgentClient -> ACorrId -> UserId -> ConfirmationId -> Maybe ByteString -> AE ()
rejectContactAsync c = withAgentEnv c .:: rejectContactAsync' c
{-# INLINE rejectContactAsync #-}

deleteRequestInvitation :: AgentClient -> InvitationId -> AE ()
deleteRequestInvitation c invId = withAgentEnv c $ withStore' c (`deleteInvitation` invId)

sendServiceReply :: AgentClient -> NetworkRequestMode -> UserId -> InvitationId -> MsgBody -> AE ConnId
sendServiceReply c = withAgentEnv c .:: sendServiceReply' c
{-# INLINE sendServiceReply #-}

sendServiceReplyAsync :: AgentClient -> ACorrId -> UserId -> InvitationId -> MsgBody -> AE ConnId
sendServiceReplyAsync c = withAgentEnv c .:: sendServiceReplyAsync' c
{-# INLINE sendServiceReplyAsync #-}

rejectServiceRequest :: AgentClient -> NetworkRequestMode -> UserId -> InvitationId -> Maybe ByteString -> AE ()
rejectServiceRequest c = withAgentEnv c .:: rejectServiceRequest' c
{-# INLINE rejectServiceRequest #-}

rejectServiceRequestAsync :: AgentClient -> ACorrId -> UserId -> InvitationId -> Maybe ByteString -> AE ()
rejectServiceRequestAsync c = withAgentEnv c .:: rejectServiceRequestAsync' c
{-# INLINE rejectServiceRequestAsync #-}

sendServiceRequest :: AgentClient -> NetworkRequestMode -> UserId -> ConnectionRequestUri 'CMContact -> Maybe NominalDiffTime -> Maybe C.PrivateKeyEd25519 -> MsgBody -> AE MsgBody
sendServiceRequest c nm userId cReq timeout_ signKey_ payload = withAgentEnv c $ sendServiceRequest' c nm userId cReq timeout_ signKey_ payload
{-# INLINE sendServiceRequest #-}

sendServiceRequestAsync :: AgentClient -> UserId -> ConnectionRequestUri 'CMContact -> Maybe NominalDiffTime -> Maybe C.PrivateKeyEd25519 -> MsgBody -> AE MsgBody
sendServiceRequestAsync c = withAgentEnv c .::. sendServiceRequestAsync' c
{-# INLINE sendServiceRequestAsync #-}

data DatabaseDiff a = DatabaseDiff
  { missingIds :: [a],
    extraIds :: [a]
  }
  deriving (Show)

instance Functor DatabaseDiff where
  fmap f DatabaseDiff {missingIds, extraIds} =
    DatabaseDiff {missingIds = map f missingIds, extraIds = map f extraIds}

compareConnections :: AgentClient -> [UserId] -> [ConnId] -> AE (DatabaseDiff UserId, DatabaseDiff ConnId)
compareConnections c = withAgentEnv c .: compareConnections' c
{-# INLINE compareConnections #-}

syncConnections :: AgentClient -> [UserId] -> [ConnId] -> AE (DatabaseDiff UserId, DatabaseDiff ConnId)
syncConnections c = withAgentEnv c .: syncConnections' c
{-# INLINE syncConnections #-}

-- | Subscribe to receive connection messages (SUB command)
subscribeConnection :: AgentClient -> ConnId -> AE ()
subscribeConnection c = withAgentEnv c . subscribeConnection' c
{-# INLINE subscribeConnection #-}

-- | Subscribe to receive connection messages from multiple connections, batching commands when possible
subscribeConnections :: AgentClient -> [ConnId] -> AE (Map ConnId (Either AgentErrorType ()))
subscribeConnections c = withAgentEnv c . subscribeConnections' c
{-# INLINE subscribeConnections #-}

-- | Subscribe to all connections
subscribeAllConnections :: AgentClient -> Bool -> Maybe UserId -> AE ()
subscribeAllConnections c = withAgentEnv c .: subscribeAllConnections' c

-- | Get messages for connections (GET commands)
getConnectionMessages :: AgentClient -> NonEmpty ConnMsgReq -> IO (NonEmpty (Either AgentErrorType (Maybe SMPMsgMeta)))
getConnectionMessages c = withAgentEnv' c . getConnectionMessages' c
{-# INLINE getConnectionMessages #-}

-- | Get connections for received notification
getNotificationConns :: AgentClient -> C.CbNonce -> ByteString -> AE (NonEmpty NotificationInfo)
getNotificationConns c = withAgentEnv c .: getNotificationConns' c
{-# INLINE getNotificationConns #-}

resubscribeConnection :: AgentClient -> ConnId -> AE ()
resubscribeConnection c = withAgentEnv c . resubscribeConnection' c
{-# INLINE resubscribeConnection #-}

resubscribeConnections :: AgentClient -> [ConnId] -> AE (Map ConnId (Either AgentErrorType ()))
resubscribeConnections c = withAgentEnv c . resubscribeConnections' c
{-# INLINE resubscribeConnections #-}

subscribeClientServices :: AgentClient -> UserId -> AE (Map SMPServer (Either AgentErrorType ServiceSubResult))
subscribeClientServices c = withAgentEnv c . subscribeClientServices' c
{-# INLINE subscribeClientServices #-}

-- | Send message to the connection (SEND command)
sendMessage :: AgentClient -> ConnId -> PQEncryption -> MsgFlags -> MsgBody -> AE (AgentMsgId, PQEncryption)
sendMessage c = withAgentEnv c .:: sendMessage' c
{-# INLINE sendMessage #-}

data ValueOrRef a = VRValue (Maybe Int) a | VRRef Int

instance Functor ValueOrRef where
  fmap f = \case
    VRValue i_ a -> VRValue i_ (f a)
    VRRef i -> VRRef i

vrValue :: a -> ValueOrRef a
vrValue = VRValue Nothing

-- When sending multiple messages to the same connection,
-- only the first MsgReq for this connection should have non-empty ConnId.
-- All subsequent MsgReq in traversable for this connection must be empty.
-- This is done to optimize processing by grouping all messages to one connection together.
-- Also, repeated msg bodies should us MBRef constructor to reference previously used body.
-- It is an error:
-- - to use MBBody with the same Int
-- - to use MBRef with Int that wasn't previously used in MBBody
type MsgReq = (ConnId, PQEncryption, MsgFlags, ValueOrRef MsgBody)

-- | Send multiple messages to different connections (SEND command)
sendMessages :: AgentClient -> [MsgReq] -> AE [Either AgentErrorType (AgentMsgId, PQEncryption)]
sendMessages c = withAgentEnv c . sendMessages' c
{-# INLINE sendMessages #-}

sendMessagesB :: Traversable t => AgentClient -> t (Either AgentErrorType MsgReq) -> AE (t (Either AgentErrorType (AgentMsgId, PQEncryption)))
sendMessagesB c = withAgentEnv c . sendMessagesB' c
{-# INLINE sendMessagesB #-}

ackMessage :: AgentClient -> ConnId -> AgentMsgId -> Maybe MsgReceiptInfo -> AE ()
ackMessage c = withAgentEnv c .:. ackMessage' c Nothing
{-# INLINE ackMessage #-}

getConnectionQueueInfo :: AgentClient -> NetworkRequestMode -> ConnId -> AE ServerQueueInfo
getConnectionQueueInfo c = withAgentEnv c .: getConnectionQueueInfo' c
{-# INLINE getConnectionQueueInfo #-}

-- | Switch connection to the new receive queue
switchConnection :: AgentClient -> NetworkRequestMode -> ConnId -> AE ConnectionStats
switchConnection c = withAgentEnv c .: switchConnection' c
{-# INLINE switchConnection #-}

-- | Abort switching connection to the new receive queue
abortConnectionSwitch :: AgentClient -> ConnId -> AE ConnectionStats
abortConnectionSwitch c = withAgentEnv c . abortConnectionSwitch' c
{-# INLINE abortConnectionSwitch #-}

-- | Re-synchronize connection ratchet keys
synchronizeRatchet :: AgentClient -> ConnId -> PQSupport -> Bool -> AE ConnectionStats
synchronizeRatchet c = withAgentEnv c .:. synchronizeRatchet' c
{-# INLINE synchronizeRatchet #-}

#if !defined(dbPostgres)
-- | Gives the connection to another device of the user: returns its snapshot and stops holding it.
-- The connection and its queues stay in the database, without the ratchet.
exportConnection :: AgentClient -> ConnId -> AE ConnSnapshot
exportConnection c = withAgentEnv c . exportConnection' c
{-# INLINE exportConnection #-}

-- | Takes the connection from another device of the user and subscribes to it.
importConnection :: AgentClient -> UserId -> ConnSnapshot -> AE ()
importConnection c = withAgentEnv c .: importConnection' c
{-# INLINE importConnection #-}

-- | Marks the connection as a connection to a device that the user did not confirm yet: its messages are
-- device messages and it is never given away, but its lease messages are ignored and it gets none.
-- To be called before the connection can receive messages (when it is created or joined).
prepareDeviceConnection :: AgentClient -> ConnId -> AE ()
prepareDeviceConnection c = withAgentEnv c . prepareDeviceConnection' c
{-# INLINE prepareDeviceConnection #-}

-- | Marks the connection as a connection to another device of the user, that the user confirmed.
-- Such a connection is never given away, its messages are device messages, and the device takes part in the leases.
setDeviceConnection :: AgentClient -> ConnId -> AE ()
setDeviceConnection c = withAgentEnv c . setDeviceConnection' c
{-# INLINE setDeviceConnection #-}

-- | Sends the message of the client to another device of the user.
sendDeviceMessage :: AgentClient -> ConnId -> MsgFlags -> MsgBody -> AE (AgentMsgId, PQEncryption)
sendDeviceMessage c = withAgentEnv c .:. sendDeviceMessage' c
{-# INLINE sendDeviceMessage #-}

-- | Asks the other devices of the user for the connection. The device that holds it gives it when it can
-- (LEASE True event); the request is not repeated and can remain without an answer.
requestConnection :: AgentClient -> UserId -> ConnId -> AE ()
requestConnection c userId = withAgentEnv c . requestConnection' c userId
{-# INLINE requestConnection #-}

-- | Takes a connection that another device of the user has, without that device: for a device that the user
-- removed from the profile without asking it (it is lost, or does not answer). This device does not have the
-- state of the connection that the other device has: it subscribes to the queues with the keys that all devices
-- have, and agrees new keys of the ratchet with the peer (as for a connection with broken encryption); the peer
-- sees it as such. Messages that the other device received and did not give are not on this device.
-- R-TAKEOVER (E8): a notice of the takeover (LMForced, with the new epoch) goes to every device of the user,
-- forgotten ones too, and this device holds, subscribes and agrees the keys only when the routers accepted the
-- notices and the fence interval passed after that (with its grace and the clock tolerance). A device that holds
-- the connection then has read the notice and stopped, or its fence is closed (R-FENCE). Until then the connection
-- is not held here. A takeover that did not end when the agent stopped goes on when it starts (resumeLeaseGrants).
-- Returns False when this device has the connection already; True when the takeover started (the LEASE event
-- comes when it ends).
takeConnectionForced :: AgentClient -> UserId -> ConnId -> AE Bool
takeConnectionForced c userId = withAgentEnv c . takeConnectionForced' c userId
{-# INLINE takeConnectionForced #-}

-- | The device of this connection was removed from the profile, by this device or by another one: it is not asked
-- for connections and gets none (its requests are ignored), but its connection stays until it says that it left,
-- so that its notices of forced takeovers are read and it gets the notices of this device (E8 e9a30: a queue that is
-- deleted unread loses a notice, and a forgotten device that still runs must be fenced by later takeovers).
forgetDeviceConnection :: AgentClient -> ConnId -> AE ()
forgetDeviceConnection c connId = withAgentEnv c $ do
  -- E9vf10c: a device that the restore quarantine waits for: its flags are cleared and the other devices wait again
  -- (forgetRestoredDevice), in one transaction with the forget
  withStore' c $ \db -> forgetRestoredDevice db connId >> setDeviceConnForgotten db connId
  -- E9vf4: the forget is the user's sign that the device is gone, so a notice that its router refused with AUTH
  -- counts as read now (authNoticeWaits in runSmpQueueMsgDelivery). Its delivery tries again at once, not after the
  -- slow retry interval: a forced takeover or a removal that waits for it ends.
  withStore' c (`getConn` connId) >>= \case
    Right (SomeConn _ (DuplexConnection _ _ sqs)) ->
      atomically $ forM_ sqs $ \sq ->
        TM.lookup (qAddress sq) (smpDeliveryWorkers c) >>= mapM_ (\(_, retryLock) -> tryPutTMVar retryLock ())
    _ -> pure ()

-- | This device removes the device of this connection from the profile (or forgets it): the removal goes as a lease
-- message, so that its agent processes it before it acknowledges it, whatever its client does (E8, #199 comment 513).
sendDeviceRemoved :: AgentClient -> ConnId -> AE ()
sendDeviceRemoved c deviceConnId = withAgentEnv c . void $ sendMessage' c deviceConnId PQEncOn SMP.noMsgFlags $ smpEncode $ DMLease LMRemoved

-- | The device of the user left the profile (abandonConnections sets it), or is a device of the profile again (False):
-- a device that left accepts no grants (E8, #199 comment 511: a holder without connections to the devices cannot be
-- fenced).
setLeaseUserLeft :: AgentClient -> UserId -> Bool -> AE ()
setLeaseUserLeft c userId left = withAgentEnv c $ withStore' c $ \db -> setUserLeft db userId left

-- | The connections that this device gave to the device of this connection and does not have: when that device
-- leaves, what it did not give back or abandon is taken by force (a grant that came after it left was refused).
getConnsGrantedTo :: AgentClient -> ConnId -> AE [ConnId]
getConnsGrantedTo c deviceConnId = withAgentEnv c $ withStore' c (`getGrantedTo` deviceConnId)

-- | This device leaves the profile and could not give these connections: it stops holding them without giving
-- them (it must not send on them any more: another device takes them by force). The client passes what it still
-- holds after giving what it could. The forced takeovers of this device for the user that did not end stop too
-- (a device that left must not hold after its takeover ends). Returns all connections that this device left.
abandonConnections :: AgentClient -> UserId -> [ConnId] -> AE [ConnId]
abandonConnections c userId = withAgentEnv c . abandonConnections' c userId

-- | The connections of the user that were given or taken, and whether this device holds them. The client learns
-- of it with the LEASE event; an event that it did not process (it was stopped) is lost, and it asks when it starts.
connectionLeases :: AgentClient -> UserId -> AE [(ConnId, Bool)]
connectionLeases c userId = withAgentEnv c $ withStore' c (`getUserConnLeases` userId)

-- | E9vf10b: after a restore of the database (R-RESTORE, restoreLeasesOnStart), the device connections of the user
-- that the quarantine waits for: each device has to answer the agreement of new keys with what it knows of the leases,
-- or the user forgets it (forgetDeviceConnection). Empty when the profile is not in the quarantine. The client asks
-- (there is no event): to say which device the profile waits for, and that a device that is gone can be forgotten.
restoredDeviceConnections :: AgentClient -> UserId -> AE [ConnId]
restoredDeviceConnections c userId = withAgentEnv c $ withStore' c (`getUserDevicesRestoredWaiting` userId)

-- | E9vf10c (E8, research/E8-check-E9vf10-forget.md): the client committed the removal of the forgotten device of
-- this connection (it told the other devices, after the notice of the removal aged), or asks again (Nothing). The
-- commit is recorded for that device only, and only when its forget made the others wait again (setDeviceRemovalCommitted;
-- E8's re-check, 6 (i)). Then, unless another such removal is not committed yet (getUserStateAskHeld), each device
-- connection that waits for its state (rcv_restored 3) without a request gets a new request ID; with again (when the
-- client starts), those with a request get theirs again. The client sends it to that device after the "removed";
-- only the LMStateDone with it ends the wait.
askDevicesLeaseState :: AgentClient -> UserId -> Maybe ConnId -> Bool -> AE [(ConnId, Int64)]
askDevicesLeaseState c userId removedConnId_ again = withAgentEnv c $ do
  g <- asks random
  withStore' c $ \db -> do
    mapM_ (setDeviceRemovalCommitted db) removedConnId_
    held <- getUserStateAskHeld db userId
    if held
      then pure []
      else do
        conns <- getDeviceConnsStateAsk db userId
        fmap catMaybes . forM conns $ \(connId, ask_) -> case ask_ of
          Nothing -> do
            askId <- either (const 0) id . smpDecode <$> atomically (C.randomBytes 8 g)
            setDeviceStateAsk db connId askId
            pure $ Just (connId, askId)
          Just askId
            | again -> pure $ Just (connId, askId)
            | otherwise -> pure Nothing

-- | E9vf10c (E8's re-check 2, N1): the client committed the removals of the devices of these connections before the
-- agent recorded commits (removal_told), and says so when it starts: their forgets do not hold the state requests.
markDeviceRemovalsTold :: AgentClient -> [ConnId] -> AE ()
markDeviceRemovalsTold c connIds = withAgentEnv c $ withStore' c (`setDeviceRemovalsTold` connIds)

-- | E9vf10c: the client of this device answers the state request of its main device (the ID) after it forgot the
-- devices that the main device removed (the connections to them here that are still there): what this device knows of
-- the leases now, then LMStateDone with the ID. Only when the agent forgot each of them (E8's re-check, 2: the state
-- is checked here, in the transaction that reads what is sent, not inferred from the order of the client's events);
-- False, and nothing is sent, otherwise. A grant of such a device is accepted in a transaction that checks the forget
-- (acceptGrant), so it is in this state or it is dropped.
sendDeviceLeaseState :: AgentClient -> ConnId -> Int64 -> [ConnId] -> AE Bool
sendDeviceLeaseState c deviceConnId askId removedConnIds = withAgentEnv c $ do
  state_ <- withStore' c $ \db ->
    ifM
      (getDeviceConnsLeft db removedConnIds)
      (Just <$> ((,) <$> getUserForcedEpochs db deviceConnId <*> deviceConnForgotten db deviceConnId))
      (pure Nothing)
  forM_ state_ $ \(forced, removed) ->
    forM_ (map (uncurry LMForced) forced <> [LMRemoved | removed] <> [LMStateDone askId]) $
      void . sendMessage' c deviceConnId PQEncOn SMP.noMsgFlags . smpEncode . DMLease
  pure $ isJust state_

-- | The messages of the client (A_MSG) that the agent of this device took for the connection since the client began
-- to watch it (watchSentMsgs), with a number after this one, in their order. A client that was stopped after
-- sendMessage returned and before it recorded the number of the message asks, and does not send the message again
-- (E9d2). Only what this agent took: the messages that another device sent come with the connection too.
getSentMsgIdsAfter :: AgentClient -> ConnId -> AgentMsgId -> AE [AgentMsgId]
getSentMsgIdsAfter c connId afterId = withAgentEnv c $ withStore' c $ \db -> getSndTakenAfter db connId afterId

-- | The client begins to watch the messages that the agent takes for the connection (True: what was recorded is
-- forgotten first), or stops (False).
watchSentMsgs :: AgentClient -> ConnId -> Bool -> AE ()
watchSentMsgs c connId watch = withAgentEnv c $ withStore' c $ \db -> watchSndTaken db connId watch

-- | Gives the connections that this device holds to another device of the user that did not ask for them
-- (R-SLEEP, R-BG, R-QUIT: the device stops and gives its conversations to the main device).
-- Returns the connections that were given: a connection with messages to deliver, or with the fence closed, stays.
releaseConnections :: AgentClient -> ConnId -> [ConnId] -> AE [ConnId]
releaseConnections c deviceConnId = withAgentEnv c . releaseConnections' c deviceConnId
{-# INLINE releaseConnections #-}

-- | While it is kept, this device does not give the connection to another device of the user, asked or not:
-- the other device asks again, as it does while this device has messages to send. For the time of a call:
-- its signalling has to reach the device that has the call. A holder is free to delay a grant; this is not stored.
keepConnection :: AgentClient -> ConnId -> Bool -> IO ()
keepConnection c connId keep = atomically $ modifyTVar' (leaseKept c) $ (if keep then S.insert else S.delete) connId

-- | Whether the connection has messages that are not sent to the router yet, or commands that are not done:
-- before a device leaves a profile, the grants it made have to be sent to the other device.
connectionHasWork :: AgentClient -> ConnId -> AE Bool
connectionHasWork c connId = withAgentEnv c $ do
  grants <- withStore' c (`getLeaseGrants` connId)
  (not (null grants) ||) <$> withStore' c (`connHasWork` connId)

-- | Sends the grants that were made but not sent before the agent stopped.
resumeLeaseGrants :: AgentClient -> AE ()
resumeLeaseGrants c = withAgentEnv c $ resumeLeaseGrants' c
{-# INLINE resumeLeaseGrants #-}
#endif

-- | Suspend SMP agent connection (OFF command)
suspendConnection :: AgentClient -> NetworkRequestMode -> ConnId -> AE ()
suspendConnection c = withAgentEnv c .: suspendConnection' c
{-# INLINE suspendConnection #-}

-- | Delete SMP agent connection (DEL command)
deleteConnection :: AgentClient -> NetworkRequestMode -> ConnId -> AE ()
deleteConnection c = withAgentEnv c .: deleteConnection' c
{-# INLINE deleteConnection #-}

-- | Delete multiple connections, batching commands when possible
deleteConnections :: AgentClient -> NetworkRequestMode -> [ConnId] -> AE (Map ConnId (Either AgentErrorType ()))
deleteConnections c = withAgentEnv c .: deleteConnections' c
{-# INLINE deleteConnections #-}

-- | get servers used for connection
getConnectionServers :: AgentClient -> ConnId -> AE ConnectionStats
getConnectionServers c = withAgentEnv c . getConnectionServers' c
{-# INLINE getConnectionServers #-}

-- | get connection ratchet associated data hash for verification (should match peer AD hash)
getConnectionVerifyCodes :: AgentClient -> ConnId -> AE ConnVerifyCodes
getConnectionVerifyCodes c = withAgentEnv c . getConnectionVerifyCodes' c
{-# INLINE getConnectionVerifyCodes #-}

getConnectionsVerifyCodes :: AgentClient -> [ConnId] -> AE (Map ConnId ConnVerifyCodes)
getConnectionsVerifyCodes c = withAgentEnv c . getConnectionsVerifyCodes' c
{-# INLINE getConnectionsVerifyCodes #-}

-- | Test protocol server
testProtocolServer :: forall p. ProtocolTypeI p => AgentClient -> NetworkRequestMode -> UserId -> ProtoServerWithAuth p -> IO (Either ProtocolTestFailure (Maybe (Either String ServerPublicInfo)))
testProtocolServer c nm userId srv = withAgentEnv' c $ case protocolTypeI @p of
  SPSMP -> runSMPServerTest c nm userId srv
  SPXFTP -> runXFTPServerTest c nm userId srv
  SPNTF -> maybe (Right Nothing) Left <$> runNTFServerTest c nm userId srv

-- | set SOCKS5 proxy on/off and optionally set TCP timeouts for fast network
setNetworkConfig :: AgentClient -> NetworkConfig -> AE ()
setNetworkConfig c@AgentClient {useNetworkConfig, proxySessTs} cfg' = do
  ts <- liftIO getCurrentTime
  (ok, changed) <- atomically $ do
    useServices <- readTVar $ useClientServices c
    if any id useServices && sessionMode cfg' == TSMEntity
      then pure (False, False)
      else do
        (_, cfg) <- readTVar useNetworkConfig
        let changed = cfg /= cfg'
            !cfgSlow = slowNetworkConfig cfg'
        when changed $ writeTVar useNetworkConfig (cfgSlow, cfg')
        when (socksProxy cfg /= socksProxy cfg') $ writeTVar proxySessTs ts
        pure (True, changed)
  unless ok $ throwE $ CMD PROHIBITED "setNetworkConfig"
  when changed $ liftIO $ reconnectAllServers c

setUserNetworkInfo :: AgentClient -> UserNetworkInfo -> IO ()
setUserNetworkInfo c@AgentClient {userNetworkInfo, userNetworkUpdated} ni = withAgentEnv' c $ do
  ts' <- liftIO getCurrentTime
  i <- asks $ userOfflineDelay . config
  -- if network offline event happens in less than `userOfflineDelay` after the previous event, it is ignored
  atomically . whenM ((isOnline ni ||) <$> notRecentlyChanged ts' i) $ do
    writeTVar userNetworkInfo ni
    writeTVar userNetworkUpdated $ Just ts'
  where
    notRecentlyChanged ts' i =
      maybe True (\ts -> diffUTCTime ts' ts > i) <$> readTVar userNetworkUpdated

reconnectAllServers :: AgentClient -> IO ()
reconnectAllServers c = do
  reconnectServerClients c smpClients
  reconnectServerClients c xftpClients
  reconnectServerClients c ntfClients

-- | Register device notifications token
registerNtfToken :: AgentClient -> NetworkRequestMode -> DeviceToken -> NotificationsMode -> AE NtfTknStatus
registerNtfToken c = withAgentEnv c .:. registerNtfToken' c
{-# INLINE registerNtfToken #-}

-- | Verify device notifications token
verifyNtfToken :: AgentClient -> NetworkRequestMode -> DeviceToken -> C.CbNonce -> ByteString -> AE ()
verifyNtfToken c = withAgentEnv c .:: verifyNtfToken' c
{-# INLINE verifyNtfToken #-}

checkNtfToken :: AgentClient -> NetworkRequestMode -> DeviceToken -> AE NtfTknStatus
checkNtfToken c = withAgentEnv c .: checkNtfToken' c
{-# INLINE checkNtfToken #-}

deleteNtfToken :: AgentClient -> DeviceToken -> AE ()
deleteNtfToken c = withAgentEnv c . deleteNtfToken' c
{-# INLINE deleteNtfToken #-}

getNtfToken :: AgentClient -> AE (DeviceToken, NtfTknStatus, NotificationsMode, NtfServer)
getNtfToken c = withAgentEnv c $ getNtfToken' c
{-# INLINE getNtfToken #-}

getNtfTokenData :: AgentClient -> AE NtfToken
getNtfTokenData c = withAgentEnv c $ getNtfTokenData' c
{-# INLINE getNtfTokenData #-}

-- | Set connection notifications on/off
toggleConnectionNtfs :: AgentClient -> ConnId -> Bool -> AE ()
toggleConnectionNtfs c = withAgentEnv c .: toggleConnectionNtfs' c
{-# INLINE toggleConnectionNtfs #-}

xftpStartWorkers :: AgentClient -> Maybe FilePath -> AE ()
xftpStartWorkers c = withAgentEnv c . startXFTPWorkers c
{-# INLINE xftpStartWorkers #-}

xftpStartSndWorkers :: AgentClient -> Maybe FilePath -> AE ()
xftpStartSndWorkers c = withAgentEnv c . startXFTPSndWorkers c
{-# INLINE xftpStartSndWorkers #-}

-- | Receive XFTP file
xftpReceiveFile :: AgentClient -> UserId -> ValidFileDescription 'FRecipient -> Maybe CryptoFileArgs -> Bool -> AE RcvFileId
xftpReceiveFile c = withAgentEnv c .:: xftpReceiveFile' c
{-# INLINE xftpReceiveFile #-}

xftpPrepareReceiveFile :: AgentClient -> UserId -> ValidFileDescription 'FRecipient -> Maybe CryptoFileArgs -> Bool -> AE RcvFileId
xftpPrepareReceiveFile c = withAgentEnv c .:: xftpPrepareReceiveFile' c
{-# INLINE xftpPrepareReceiveFile #-}

xftpStartReceiveFile :: AgentClient -> RcvFileId -> AE ()
xftpStartReceiveFile c = withAgentEnv c . xftpStartReceiveFile' c
{-# INLINE xftpStartReceiveFile #-}

-- | Delete XFTP rcv file (deletes work files from file system and db records)
xftpDeleteRcvFile :: AgentClient -> RcvFileId -> IO ()
xftpDeleteRcvFile c = withAgentEnv' c . xftpDeleteRcvFile' c
{-# INLINE xftpDeleteRcvFile #-}

-- | Delete multiple rcv files, batching operations when possible (deletes work files from file system and db records)
xftpDeleteRcvFiles :: AgentClient -> [RcvFileId] -> IO ()
xftpDeleteRcvFiles c = withAgentEnv' c . xftpDeleteRcvFiles' c
{-# INLINE xftpDeleteRcvFiles #-}

-- | Send XFTP file
xftpSendFile :: AgentClient -> UserId -> CryptoFile -> Int -> Maybe Word32 -> AE SndFileId
xftpSendFile c = withAgentEnv c .:: xftpSendFile' c
{-# INLINE xftpSendFile #-}

-- | Send XFTP file
xftpSendDescription :: AgentClient -> UserId -> ValidFileDescription 'FRecipient -> Int -> AE SndFileId
xftpSendDescription c = withAgentEnv c .:. xftpSendDescription' c
{-# INLINE xftpSendDescription #-}

xftpPrepareSendFile :: AgentClient -> UserId -> CryptoFile -> Int -> Maybe Word32 -> AE SndFileId
xftpPrepareSendFile c = withAgentEnv c .:: xftpPrepareSendFile' c
{-# INLINE xftpPrepareSendFile #-}

xftpPrepareSendDescription :: AgentClient -> UserId -> ValidFileDescription 'FRecipient -> Int -> AE SndFileId
xftpPrepareSendDescription c = withAgentEnv c .:. xftpPrepareSendDescription' c
{-# INLINE xftpPrepareSendDescription #-}

xftpStartSendFile :: AgentClient -> SndFileId -> AE ()
xftpStartSendFile c = withAgentEnv c . xftpStartSendFile' c
{-# INLINE xftpStartSendFile #-}

-- | Delete XFTP snd file internally (deletes work files from file system and db records)
xftpDeleteSndFileInternal :: AgentClient -> SndFileId -> IO ()
xftpDeleteSndFileInternal c = withAgentEnv' c . deleteSndFileInternal c
{-# INLINE xftpDeleteSndFileInternal #-}

-- | Delete multiple snd files internally, batching operations when possible (deletes work files from file system and db records)
xftpDeleteSndFilesInternal :: AgentClient -> [SndFileId] -> IO ()
xftpDeleteSndFilesInternal c = withAgentEnv' c . deleteSndFilesInternal c
{-# INLINE xftpDeleteSndFilesInternal #-}

-- | Delete XFTP snd file chunks on servers
xftpDeleteSndFileRemote :: AgentClient -> UserId -> SndFileId -> ValidFileDescription 'FSender -> IO ()
xftpDeleteSndFileRemote c = withAgentEnv' c .:. deleteSndFileRemote c
{-# INLINE xftpDeleteSndFileRemote #-}

-- | Delete XFTP snd file chunks on servers for multiple snd files, batching operations when possible
xftpDeleteSndFilesRemote :: AgentClient -> UserId -> [(SndFileId, ValidFileDescription 'FSender)] -> IO ()
xftpDeleteSndFilesRemote c = withAgentEnv' c .: deleteSndFilesRemote c
{-# INLINE xftpDeleteSndFilesRemote #-}

-- | The complete uploads that are kept: SFDONE was given, and the upload was not deleted (E9d5b)
xftpGetCompleteSndFiles :: AgentClient -> AE [SndFileId]
xftpGetCompleteSndFiles c = withAgentEnv c $ xftpGetCompleteSndFiles' c
{-# INLINE xftpGetCompleteSndFiles #-}

-- | SFDONE of a complete upload again, with the same descriptions, until the upload is deleted (E9d5b)
xftpGetSndFileDone :: AgentClient -> SndFileId -> AE (Maybe (AEvent 'AESndFile))
xftpGetSndFileDone c = withAgentEnv c . xftpGetSndFileDone' c
{-# INLINE xftpGetSndFileDone #-}

-- | Create new remote host pairing
rcNewHostPairing :: AgentClient -> IO RCHostPairing
rcNewHostPairing AgentClient {agentEnv = Env {random}} = newRCHostPairing random
{-# INLINE rcNewHostPairing #-}

-- | start TLS server for remote host with optional multicast
rcConnectHost :: AgentClient -> RCHostPairing -> J.Value -> Bool -> Maybe RCCtrlAddress -> Maybe Word16 -> AE RCHostConnection
rcConnectHost AgentClient {agentEnv = Env {random}} = withExceptT RCP .::. connectRCHost random
{-# INLINE rcConnectHost #-}

-- | connect to remote controller via URI
rcConnectCtrl :: AgentClient -> RCVerifiedInvitation -> Maybe RCCtrlPairing -> J.Value -> AE RCCtrlConnection
rcConnectCtrl AgentClient {agentEnv = Env {random}} = withExceptT RCP .:. connectRCCtrl random
{-# INLINE rcConnectCtrl #-}

-- | connect to known remote controller via multicast
rcDiscoverCtrl :: AgentClient -> NonEmpty RCCtrlPairing -> AE (RCCtrlPairing, RCVerifiedInvitation)
rcDiscoverCtrl AgentClient {agentEnv = Env {multicastSubscribers = subs}} = withExceptT RCP . discoverRCCtrl subs
{-# INLINE rcDiscoverCtrl #-}

resetAgentServersStats :: AgentClient -> AE ()
resetAgentServersStats c = withAgentEnv c $ resetAgentServersStats' c
{-# INLINE resetAgentServersStats #-}

withAgentEnv' :: AgentClient -> AM' a -> IO a
withAgentEnv' c = (`runReaderT` agentEnv c)
{-# INLINE withAgentEnv' #-}

withAgentEnv :: AgentClient -> AM a -> AE a
withAgentEnv c a = ExceptT $ runExceptT a `runReaderT` agentEnv c
{-# INLINE withAgentEnv #-}

logConnection :: AgentClient -> Bool -> IO ()
logConnection c connected =
  let event = if connected then "connected to" else "disconnected from"
   in logInfo $ T.unwords ["client", tshow (clientId c), event, "Agent"]

createUser' :: AgentClient -> Bool -> NonEmpty (ServerCfg 'PSMP) -> NonEmpty (ServerCfg 'PXFTP) -> AM UserId
createUser' c useService smp xftp = do
  liftIO $ checkUserServers "createUser SMP" smp
  liftIO $ checkUserServers "createUser XFTP" xftp
  userId <- withStore' c createUserRecord
  ok <- atomically $ do
    (cfg, _) <- readTVar $ useNetworkConfig c
    if useService && sessionMode cfg == TSMEntity
      then pure False
      else do
        TM.insert userId (mkUserServers smp) $ smpServers c
        TM.insert userId (mkUserServers xftp) $ xftpServers c
        TM.insert userId useService $ useClientServices c
        pure True
  unless ok $ do
    withStore c (`deleteUserRecord` userId)
    throwE $ CMD PROHIBITED "createUser'"
  pure userId

deleteUser' :: AgentClient -> UserId -> Bool -> AM ()
deleteUser' c@AgentClient {smpServersStats, xftpServersStats} userId delSMPQueues = do
  if delSMPQueues
    then do
      connIds <- withStore c (`setUserDeleted` userId)
      -- The connections that another device of the user has now are not deleted at the routers: they are the
      -- conversations of the profile on that device. This device forgets them.
      notHeld <- withStore' c getNotHeldConns
      let (gone, own) = partition (`S.member` notHeld) connIds
      withStore' c $ \db -> forM_ gone $ deleteConnRecord db
      deleteConnectionsAsync_ delUser c False own
      withStore' c deleteOrphanLeases
    else do
      withStore c (`deleteUserRecord` userId)
      -- the lease records of the connections of the user: they are not removed with the connections
      withStore' c deleteOrphanLeases
  atomically $ TM.delete userId $ smpServers c
  atomically $ TM.delete userId $ xftpServers c
  atomically $ TM.delete userId $ useClientServices c
  atomically $ modifyTVar' smpServersStats $ M.filterWithKey (\(userId', _) _ -> userId' /= userId)
  atomically $ modifyTVar' xftpServersStats $ M.filterWithKey (\(userId', _) _ -> userId' /= userId)
  lift $ saveServersStats c
  where
    delUser =
      whenM (withStore' c (`deleteUserWithoutConns` userId)) . atomically $
        writeTBQueue (subQ c) ("", "", AEvt SAENone $ DEL_USER userId)

setUserService' :: AgentClient -> UserId -> Bool -> AM ()
setUserService' c userId enable = do
  (ok, changed) <- atomically $ do
    (cfg, _) <- readTVar $ useNetworkConfig c
    if enable && sessionMode cfg == TSMEntity
      then pure (False, False)
      else do
        wasEnabled <- fromMaybe False <$> TM.lookup userId (useClientServices c)
        let changed = enable /= wasEnabled
        when changed $ TM.insert userId enable $ useClientServices c
        pure (True, changed)
  unless ok $ throwE $ CMD PROHIBITED "setUserService"
  when (changed && not enable) $ withStore' c (`deleteClientServices` userId)

newConnAsync :: ConnectionModeI c => AgentClient -> ACorrId -> ConnId -> Bool -> SConnectionMode c -> CR.InitialKeys -> UseRatchetKeys -> SubscriptionMode -> AM ()
newConnAsync c corrId connId enableNtfs cMode pqInitKeys useDR subMode =
  enqueueCommand c corrId connId Nothing $ AClientCommand $ NEW enableNtfs (ACM cMode) pqInitKeys subMode useDR
{-# INLINE newConnAsync #-}

newConnNoQueues :: AgentClient -> UserId -> Bool -> SConnectionMode c -> PQSupport -> AM ConnId
newConnNoQueues c userId enableNtfs cMode pqSupport = do
  g <- asks random
  connAgentVersion <- asks $ maxVersion . smpAgentVRange . config
  let cData = ConnData {userId, connId = "", connAgentVersion, enableNtfs, lastExternalSndId = 0, deleted = False, ratchetSyncState = RSOk, pqSupport, serviceRequestExpiresAt = Nothing}
  withStore c $ \db -> createNewConn db g cData cMode

-- TODO [short links] TBC, but probably we will need async join for contact addresses as the contact will be created after user confirming the connection,
-- and join should retry, the same as 1-time invitation joins.
joinConnAsync :: AgentClient -> ACorrId -> Bool -> ConnId -> Bool -> ConnectionRequestUri c -> ConnInfo -> PQSupport -> SubscriptionMode -> AM ()
joinConnAsync c corrId updateConn connId enableNtfs cReqUri@CRInvitationUri {} cInfo pqSupport subMode = do
  when updateConn $ throwE $ CMD PROHIBITED "joinConnAsync: updateConn not allowed for invitation URI"
  withInvLock c (strEncode cReqUri) "joinConnAsync" $
    lift (compatibleInvitationUri cReqUri) >>= \case
      Just _ ->
        enqueueCommand c corrId connId Nothing $ AClientCommand $ JOIN (JRConnReq enableNtfs (ACR sConnectionMode cReqUri) pqSupport) subMode cInfo
      Nothing -> throwE $ AGENT A_VERSION
joinConnAsync c corrId updateConn connId enableNtfs cReqUri@CRContactUri {} cInfo pqSupport subMode =
  lift (compatibleContactUri cReqUri) >>= \case
    Just (_, _, Compatible connAgentVersion) -> do
      when updateConn $ withStore' c $ \db -> updateNewConnJoin db connId connAgentVersion pqSupport enableNtfs
      enqueueCommand c corrId connId Nothing $ AClientCommand $ JOIN (JRConnReq enableNtfs (ACR sConnectionMode cReqUri) pqSupport) subMode cInfo
    Nothing -> throwE $ AGENT A_VERSION

allowConnectionAsync' :: AgentClient -> ACorrId -> ConnId -> ConfirmationId -> ConnInfo -> AM ()
allowConnectionAsync' c corrId connId confId ownConnInfo =
  withStore c (`getConn` connId) >>= \case
    SomeConn _ (RcvConnection _ RcvQueue {server}) ->
      enqueueCommand c corrId connId (Just server) $ AClientCommand $ LET confId ownConnInfo
    _ -> throwE $ CMD PROHIBITED "allowConnectionAsync"

-- TODO
-- Unlike `acceptContact` (synchronous version), `acceptContactAsync` uses `unacceptInvitation` in case of error,
-- because we're not taking lock here. In practice it is less likely to fail because it doesn't involve network IO,
-- and also it can't be triggered by user concurrently several times in a row. It could be improved similarly to
-- `acceptContact` by creating a new map for invitation locks and taking lock here, and removing `unacceptInvitation`
-- while marking invitation as accepted inside "lock level transaction" after successful `joinConnAsync`.
acceptContactAsync' :: AgentClient -> ACorrId -> ConnId -> Bool -> InvitationId -> ConnInfo -> PQSupport -> SubscriptionMode -> AM ()
acceptContactAsync' c corrId connId enableNtfs invId ownConnInfo pqSupport subMode = do
  Invitation {connReq} <- withStore c $ \db -> getInvitation db "acceptContactAsync'" invId
  withStore' c $ \db -> acceptInvitation db invId ownConnInfo
  let joinCmd = case connReq of
        CRInvitationDR dr -> enqueueCommand c corrId connId Nothing $ AClientCommand $ JOIN (JRInvitationDR dr) subMode ownConnInfo
        CRInvitation cReq -> joinConnAsync c corrId False connId enableNtfs cReq ownConnInfo pqSupport subMode
  joinCmd `catchAllErrors` \err -> do
    withStore' c (`unacceptInvitation` invId)
    throwE err
  withStore' c (`deleteInvitation` invId)

ackMessageAsync' :: AgentClient -> ACorrId -> ConnId -> AgentMsgId -> Maybe MsgReceiptInfo -> AM ()
ackMessageAsync' c corrId connId msgId rcptInfo_ = do
  SomeConn cType _ <- getHeldConn c connId "ackMessageAsync"
  case cType of
    SCDuplex -> enqueueAck
    SCRcv -> enqueueAck
    SCSnd -> throwE $ CONN SIMPLEX "ackMessageAsync"
    SCContact -> throwE $ CMD PROHIBITED "ackMessageAsync: SCContact"
    SCNew -> throwE $ CMD PROHIBITED "ackMessageAsync: SCNew"
  where
    enqueueAck :: AM ()
    enqueueAck =
      withStore' c storeUserAck >>= \case
        Right server -> lift . void $ getAsyncCmdWorker True c connId (Just server)
        Left (SEMsgNotFound _) -> pure ()
        Left e -> throwE $ storeError e
    storeUserAck :: DB.Connection -> IO (Either StoreError SMPServer)
    storeUserAck db = runExceptT $ do
      let mId = InternalId msgId
      RcvMsg {msgType} <- ExceptT $ getRcvMsg db connId mId
      when (isJust rcptInfo_ && msgType /= AM_A_MSG_) $ throwE $ SEAgentError $ CMD PROHIBITED "ackMessageAsync: receipt not allowed"
      (RcvQueue {server}, _) <- ExceptT $ setMsgUserAck db connId mId
      server <$ ExceptT (createCommand db corrId connId (Just server) . AClientCommand $ ACK msgId rcptInfo_)

deleteConnectionAsync' :: AgentClient -> Bool -> ConnId -> AM ()
deleteConnectionAsync' c waitDelivery connId = deleteConnectionsAsync' c waitDelivery [connId]
{-# INLINE deleteConnectionAsync' #-}

deleteConnectionsAsync' :: AgentClient -> Bool -> [ConnId] -> AM ()
deleteConnectionsAsync' = deleteConnectionsAsync_ $ pure ()
{-# INLINE deleteConnectionsAsync' #-}

deleteConnectionsAsync_ :: AM () -> AgentClient -> Bool -> [ConnId] -> AM ()
deleteConnectionsAsync_ onSuccess c waitDelivery connIds = case connIds of
  [] -> onSuccess
  _ -> do
    (_, rqs, connIds') <- prepareDeleteConnections_ getConns c waitDelivery connIds
    withStore' c $ \db -> forM_ connIds' $ setConnDeleted db waitDelivery
    void . lift . forkIO $
      withLock' (deleteLock c) "deleteConnectionsAsync" $
        deleteConnQueues c NRMBackground waitDelivery True rqs >> void (runExceptT onSuccess)

-- | Add connection to the new receive queue
switchConnectionAsync' :: AgentClient -> ACorrId -> ConnId -> AM ConnectionStats
switchConnectionAsync' c corrId connId =
  withConnLock c connId "switchConnectionAsync" $
    getHeldConn c connId "switchConnectionAsync" >>= \case
      SomeConn _ (DuplexConnection cData rqs@(rq :| _rqs) sqs)
        | isJust (switchingRQ rqs) -> throwE $ CMD PROHIBITED "switchConnectionAsync: already switching"
        | otherwise -> do
            when (ratchetSyncSendProhibited cData) $ throwE $ CMD PROHIBITED "switchConnectionAsync: send prohibited"
            checkDeviceRotation c cData
            rq1 <- withStore' c $ \db -> setRcvSwitchStatus db rq $ Just RSSwitchStarted
            enqueueCommand c corrId connId Nothing $ AClientCommand SWCH
            let rqs' = updatedQs rq1 rqs
            connectionStats c $ DuplexConnection cData rqs' sqs
      _ -> throwE $ CMD PROHIBITED "switchConnectionAsync: not duplex"

newConn :: ConnectionModeI c => AgentClient -> NetworkRequestMode -> UserId -> Bool -> Bool -> SConnectionMode c -> Maybe (UserConnLinkData c) -> Maybe CRClientData -> CR.InitialKeys -> UseRatchetKeys -> SubscriptionMode -> AM (ConnId, CreatedConnLink c)
newConn c nm userId enableNtfs checkNotices cMode linkData_ clientData pqInitKeys useDR subMode = do
  srv <- getSMPServer c userId
  when (checkNotices && connMode cMode == CMContact) $ checkClientNotices c srv
  connId <- newConnNoQueues c userId enableNtfs cMode (CR.connPQEncryption pqInitKeys)
  (connId,)
    <$> newRcvConnSrv c nm userId connId enableNtfs cMode linkData_ clientData pqInitKeys useDR subMode srv
      `catchE` \e -> withStore' c (`deleteConnRecord` connId) >> throwE e

-- | Prepare connection link for contact mode (no network, no database).
-- Caller provides root signing key pair and link entity ID.
prepareConnectionLink' :: AgentClient -> UserId -> C.KeyPairEd25519 -> ByteString -> Bool -> Maybe CRClientData -> CR.InitialKeys -> UseRatchetKeys -> Maybe SMPServerWithAuth -> AM (CreatedConnLink 'CMContact, PreparedLinkParams (Maybe (RatchetKeyId, CR.RcvE2EPrivRatchetParams 'C.X448)))
prepareConnectionLink' c userId rootKey linkEntityId checkNotices clientData pqInitKeys useDR srv_ = do
  srvWithAuth@(ProtoServerWithAuth srv _) <- maybe (getSMPServer c userId) pure srv_
  when checkNotices $ checkClientNotices c srvWithAuth
  addrKeys_ <- if useDR then Just <$> generateAddressRatchetKeys pqInitKeys else pure Nothing
  (connReq, params@PreparedLinkParams {plpLinkKey}) <-
    prepareLinkParams rootKey (Just linkEntityId) clientData pqInitKeys srvWithAuth QMContact (`CRContactUri` (fst <$> addrKeys_)) (snd <$> addrKeys_)
  pure (CCLink connReq $ Just $ CSLContact SLSServer CCTContact srv plpLinkKey, params)

-- | Create connection for prepared link (single network call).
createConnectionForLink' :: AgentClient -> NetworkRequestMode -> UserId -> Bool -> CreatedConnLink 'CMContact -> PreparedLinkParams (Maybe (RatchetKeyId, CR.RcvE2EPrivRatchetParams 'C.X448)) -> UserConnLinkData 'CMContact -> SubscriptionMode -> AM ConnId
createConnectionForLink' c nm userId enableNtfs (CCLink connReq _) params@PreparedLinkParams {plpLinkKey, plpRootPrivKey, plpSignedFixedData, plpRatchetKeys} userLinkData subMode = do
  g <- asks random
  AgentConfig {smpAgentVRange} <- asks config
  let CRContactUri ConnReqUriData {crSmpQueues = SMPQueueUri _ SMPQueueAddress {senderId = sndId} :| _} addrKeys_ = connReq
      userLinkData' = case addrKeys_ of
        Just arKeys -> let UserContactLinkData ucd = userLinkData in UserContactLinkData ucd {ratchetKeys = Just arKeys}
        Nothing -> userLinkData
      md = SL.encodeSignUserData SCMContact plpRootPrivKey smpAgentVRange userLinkData'
      linkData = (plpSignedFixedData, md)
  qd <- encryptContactLinkData g plpRootPrivKey plpLinkKey sndId linkData
  (connId, _, qUri) <- createLinkQueue c nm userId enableNtfs SCMContact params subMode qd $ \connId -> mapM_ (storeAddressRatchetKeys c connId) plpRatchetKeys
  let SMPQueueUri _ SMPQueueAddress {senderId = actualSndId} = qUri
  unless (actualSndId == sndId) $ throwE $ INTERNAL "createConnectionForLink: sender ID mismatch"
  pure connId

-- | Prepare one-time invitation link (no network, no database).
prepareInvitationLink' :: AgentClient -> UserId -> CR.InitialKeys -> Maybe SMPServerWithAuth -> AM (ConnectionRequestUri 'CMInvitation, PreparedLinkParams (CR.RcvE2EPrivRatchetParams 'C.X448))
prepareInvitationLink' c userId pqInitKeys srv_ = do
  g <- asks random
  srvWithAuth <- maybe (getSMPServer c userId) pure srv_
  e2eVR <- asks $ e2eEncryptVRange . config
  rootKey <- atomically $ C.generateKeyPair g
  (pks, e2eRcvParams) <- liftIO $ CR.generateRcvE2EParams g (maxVersion e2eVR) (CR.initialPQEncryption True pqInitKeys)
  prepareLinkParams rootKey Nothing Nothing pqInitKeys srvWithAuth QMMessaging (`CRInvitationUri` toVersionRangeT e2eRcvParams e2eVR) pks

-- | Create connection for prepared invitation link (single network call).
createInvitationForLink' :: AgentClient -> NetworkRequestMode -> UserId -> Bool -> ConnectionRequestUri 'CMInvitation -> PreparedLinkParams (CR.RcvE2EPrivRatchetParams 'C.X448) -> UserConnLinkData 'CMInvitation -> SubscriptionMode -> AM (ConnId, CreatedConnLink 'CMInvitation)
createInvitationForLink' c nm userId enableNtfs connReq params@PreparedLinkParams {plpLinkKey, plpRootPrivKey, plpSignedFixedData, plpInitKeys, plpRatchetKeys} userLinkData subMode = do
  g <- asks random
  AgentConfig {smpAgentVRange} <- asks config
  let CRInvitationUri ConnReqUriData {crSmpQueues = qUri@(SMPQueueUri _ SMPQueueAddress {senderId = sndId}) :| _} _ = connReq
      md = SL.encodeSignUserData SCMInvitation plpRootPrivKey smpAgentVRange userLinkData
  srvData <- liftError id $ SL.encryptLinkData g (SL.invShortLinkKdf plpLinkKey) (plpSignedFixedData, md)
  let qd = CQRMessaging $ Just CQRData {linkKey = plpLinkKey, privSigKey = plpRootPrivKey, srvReq = (sndId, srvData)}
  (connId, rq, qUri') <- createLinkQueue c nm userId enableNtfs SCMInvitation params subMode qd $ \connId -> withStore' c $ \db -> createRatchetX3dhKeys db connId plpRatchetKeys
  (connId,) <$> connReqWithShortLink plpInitKeys qUri connReq qUri' rq

-- | Generate queue keys and sign fixed link data (no network, no database).
prepareLinkParams :: ConnectionModeI c => C.KeyPairEd25519 -> Maybe ByteString -> Maybe CRClientData -> CR.InitialKeys -> SMPServerWithAuth -> QueueMode -> (ConnReqUriData -> ConnectionRequestUri c) -> k -> AM (ConnectionRequestUri c, PreparedLinkParams k)
prepareLinkParams rootKey@(_, plpRootPrivKey) linkEntityId clientData plpInitKeys plpSrvWithAuth@(ProtoServerWithAuth srv _) qm mkConnReq plpRatchetKeys = do
  g <- asks random
  AgentConfig {smpClientVRange, smpAgentVRange} <- asks config
  plpNonce@(C.CbNonce corrId) <- atomically $ C.randomCbNonce g
  plpQueueE2EKeys@(e2ePubKey, _) <- atomically $ C.generateKeyPair g
  let sndId = SMP.EntityId $ B.take 24 $ C.sha3_384 corrId
      qUri = SMPQueueUri smpClientVRange $ SMPQueueAddress srv sndId e2ePubKey (Just qm)
      connReq = mkConnReq $ ConnReqUriData SSSimplex smpAgentVRange [qUri] clientData
      (plpLinkKey, plpSignedFixedData) = SL.encodeSignFixedData rootKey smpAgentVRange connReq linkEntityId
  pure (connReq, PreparedLinkParams {plpNonce, plpQueueE2EKeys, plpLinkKey, plpRootPrivKey, plpSignedFixedData, plpSrvWithAuth, plpInitKeys, plpRatchetKeys})

-- | Create connection and its queue with link data; the connection is deleted when either step fails.
createLinkQueue :: AgentClient -> NetworkRequestMode -> UserId -> Bool -> SConnectionMode c -> PreparedLinkParams k -> SubscriptionMode -> ClntQueueReqData -> (ConnId -> AM ()) -> AM (ConnId, RcvQueue, SMPQueueUri)
createLinkQueue c nm userId enableNtfs cMode PreparedLinkParams {plpNonce, plpQueueE2EKeys, plpSrvWithAuth, plpInitKeys} subMode qd storeKeys = do
  connId <- newConnNoQueues c userId enableNtfs cMode (CR.connPQEncryption plpInitKeys)
  uncurry (connId,,)
    <$> (storeKeys connId >> createRcvQueue c nm userId connId plpSrvWithAuth enableNtfs subMode (Just plpNonce) qd plpQueueE2EKeys)
      `catchE` \e -> withStore' c (`deleteConnRecord` connId) >> throwE e

generateAddressRatchetKeys :: CR.InitialKeys -> AM (AddressRatchetKeys, (RatchetKeyId, CR.RcvE2EPrivRatchetParams 'C.X448))
generateAddressRatchetKeys pqInitKeys = do
  g <- asks random
  e2eVR <- asks $ e2eEncryptVRange . config
  let pqSupport = case pqInitKeys of CR.IKUsePQ -> PQSupportOn; _ -> PQSupportOff
  (pks, e2eParams) <- liftIO $ CR.generateRcvE2EParams g (maxVersion e2eVR) pqSupport
  ratchetKeyId <- RatchetKeyId <$> atomically (C.randomBytes 16 g)
  pure ((ratchetKeyId, toVersionRangeT e2eParams e2eVR), (ratchetKeyId, pks))

storeAddressRatchetKeys :: AgentClient -> ConnId -> (RatchetKeyId, CR.RcvE2EPrivRatchetParams 'C.X448) -> AM ()
storeAddressRatchetKeys c connId rks = do
  keep <- asks $ keepAddressKeys . config
  withStore' c $ \db -> do
    createAddressRatchetKeys db connId rks
    deleteOldAddressRatchetKeys db connId keep

newAddressRatchetKeys :: AgentClient -> ConnId -> CR.InitialKeys -> AM AddressRatchetKeys
newAddressRatchetKeys c connId pqInitKeys = do
  (ks, pks) <- generateAddressRatchetKeys pqInitKeys
  storeAddressRatchetKeys c connId pks
  pure ks

currentAddressRatchetKeys :: AgentClient -> ConnId -> AM (Maybe AddressRatchetKeys)
currentAddressRatchetKeys c connId =
  withStore' c (`getCurrentAddressRatchetKeys` connId) >>= \case
    Left _ -> pure Nothing
    Right (ratchetKeyId, pks) -> do
      e2eVR <- asks $ e2eEncryptVRange . config
      pure $ Just (ratchetKeyId, toVersionRangeT (CR.mkRcvE2ERatchetParams (maxVersion e2eVR) pks) e2eVR)

-- | Encrypt signed link data for contact mode.
encryptContactLinkData :: TVar ChaChaDRG -> C.PrivateKeyEd25519 -> LinkKey -> SMP.SenderId -> (ByteString, ByteString) -> AM ClntQueueReqData
encryptContactLinkData g privSigKey linkKey sndId linkData = do
  let (linkId, k) = SL.contactShortLinkKdf linkKey
  srvData <- liftError id $ SL.encryptLinkData g k linkData
  pure $ CQRContact $ Just CQRData {linkKey, privSigKey, srvReq = (linkId, (sndId, srvData))}

-- | Shared helper: create receive queue and set up subscriptions.
createRcvQueue :: AgentClient -> NetworkRequestMode -> UserId -> ConnId -> SMPServerWithAuth -> Bool -> SubscriptionMode -> Maybe C.CbNonce -> ClntQueueReqData -> C.KeyPairX25519 -> AM (RcvQueue, SMPQueueUri)
createRcvQueue c nm userId connId srvWithAuth@(ProtoServerWithAuth srv _) enableNtfs subMode nonce_ qd e2eKeys = do
  AgentConfig {smpClientVRange = vr} <- asks config
  ntfServer_ <- if enableNtfs then newQueueNtfServer else pure Nothing
  (rq, qUri, tSess, sessId, serviceId_) <-
    newRcvQueue_ c nm userId connId srvWithAuth vr qd (isJust ntfServer_) subMode nonce_ e2eKeys
      `catchAllErrors` \e -> liftIO (print e) >> throwE e
  incSMPServerStat c userId srv connCreated
  rq' <- withStore c $ \db -> updateNewConnRcv db connId rq subMode
  lift . when (subMode == SMSubscribe) $ addNewQueueSubscription c rq' tSess sessId serviceId_
  mapM_ (newQueueNtfSubscription c rq') ntfServer_
  pure (rq', qUri)

checkClientNotices :: AgentClient -> SMPServerWithAuth -> AM ()
checkClientNotices AgentClient {clientNotices, presetServers} (ProtoServerWithAuth srv@(ProtocolServer {host}) _) = do
  notices <- readTVarIO clientNotices
  unless (M.null notices) $ checkNotices notices =<< liftIO getSystemSeconds
  where
    srvKey
      | isPresetServer srv presetServers = Nothing -- Nothing is used as key for preset servers
      | otherwise = Just srv
    checkNotices notices ts =
      forM_ (M.lookup srvKey notices) $ \expires_ ->
        when (maybe True (ts <) expires_) $
          throwError NOTICE {server = safeDecodeUtf8 $ strEncode $ L.head host, preset = isNothing srvKey, expiresAt = roundedToUTCTime <$> expires_}

setConnShortLinkAsync' :: AgentClient -> ACorrId -> ConnId -> UserConnLinkData 'CMContact -> Maybe CRClientData -> AM ()
setConnShortLinkAsync' c corrId connId userLinkData clientData =
  withConnLock c connId "setConnShortLinkAsync" $ do
    SomeConn _ conn <- withStore c (`getConn` connId)
    srv <- case (conn, userLinkData) of
      (ContactConnection _ RcvQueue {server, shortLink}, UserContactLinkData d) -> do
        liftEitherWith (CMD PROHIBITED . ("setConnShortLinkAsync: " <>)) $ validateOwners shortLink d
        pure server
      _ -> throwE $ CMD PROHIBITED "setConnShortLinkAsync: invalid connection or mode"
    enqueueCommand c corrId connId (Just srv) $ AClientCommand $ LSET userLinkData clientData

getConnShortLinkAsync' :: AgentClient -> UserId -> ACorrId -> Maybe ConnId -> ConnShortLink 'CMContact -> AM ConnId
getConnShortLinkAsync' c userId corrId connId_ shortLink@(CSLContact _ _ srv _) = do
  connId <- case connId_ of
    Just existingConnId -> do
      -- connId and srv can be unrelated: connId is used as "mailbox" for LDATA delivery,
      -- while srv is the short link's server for the LGET request.
      -- E.g., owner's relay connection (connId, on server A) fetches relay's group link data (srv = server B).
      -- This works because enqueueCommand stores (connId, srv) independently in the commands table,
      -- the network request targets srv, and event delivery uses connId via corrId correlation.
      withStore' c $ \db -> void $ createServer db srv
      pure existingConnId
    Nothing -> do
      g <- asks random
      withStore c $ \db -> do
        void $ createServer db srv
        prepareNewConn db g
  enqueueCommand c corrId connId (Just srv) $ AClientCommand $ LGET shortLink
  pure connId
  where
    prepareNewConn db g = do
      let cData =
            ConnData
              { userId,
                connId = "",
                connAgentVersion = currentSMPAgentVersion,
                enableNtfs = False,
                lastExternalSndId = 0,
                deleted = False,
                ratchetSyncState = RSOk,
                pqSupport = PQSupportOff,
                serviceRequestExpiresAt = Nothing
              }
      createNewConn db g cData SCMInvitation

setConnShortLink' :: AgentClient -> NetworkRequestMode -> ConnId -> SConnectionMode c -> UserConnLinkData c -> Maybe CRClientData -> NewRatchetKeys -> Maybe CR.InitialKeys -> AM (ConnShortLink c)
setConnShortLink' c nm connId cMode userLinkData clientData rotateKeys pqKeys_ =
  withConnLock c connId "setConnShortLink" $ do
    SomeConn _ conn <- withStore c (`getConn` connId)
    (rq, lnkId, sl, d) <- case (conn, cMode, userLinkData) of
      (ContactConnection cData rq, SCMContact, d@UserContactLinkData {}) -> prepareContactLinkData cData rq d
      (RcvConnection _ rq, SCMInvitation, d@UserInvLinkData {}) -> prepareInvLinkData rq d
      _ -> throwE $ CMD PROHIBITED "setConnShortLink: invalid connection or mode"
    addQueueLink c nm rq lnkId d
    pure sl
  where
    prepareContactLinkData :: ConnData -> RcvQueue -> UserConnLinkData 'CMContact -> AM (RcvQueue, SMP.LinkId, ConnShortLink 'CMContact, QueueLinkData)
    prepareContactLinkData ConnData {} rq@RcvQueue {shortLink} (UserContactLinkData ucd) = do
      liftEitherWith (CMD PROHIBITED . ("setConnShortLink: " <>)) $ validateOwners shortLink ucd
      g <- asks random
      AgentConfig {smpAgentVRange} <- asks config
      -- rotate makes fresh keys from InitialKeys; otherwise keep current keys or create based on InitialKeys if there are no ratchet keys
      let currKeys = currentAddressRatchetKeys c connId
      ratchetKeys <- case pqKeys_ of
        Just pqKeys ->
          let newKeys = newAddressRatchetKeys c connId pqKeys
           in Just <$> if rotateKeys then newKeys else currKeys >>= maybe newKeys pure
        Nothing -> currKeys
      let ud = UserContactLinkData ucd {ratchetKeys}
          cslContact = CSLContact SLSServer CCTContact (qServer rq)
      (ShortLinkCreds {shortLinkId, shortLinkKey, linkPrivSigKey, linkEncFixedData}, k) <- case shortLink of
        Just creds@ShortLinkCreds {shortLinkId, shortLinkKey} -> do
          let (linkId, k) = SL.contactShortLinkKdf shortLinkKey
          unless (shortLinkId == linkId) $ throwE $ INTERNAL "setConnShortLink: link ID is not derived from link"
          pure (creds, k)
        Nothing -> newContactLinkCreds c rq clientData
      d <- liftError id $ SL.encryptUserData g k $ SL.encodeSignUserData SCMContact linkPrivSigKey smpAgentVRange ud
      pure (rq, shortLinkId, cslContact shortLinkKey, (linkEncFixedData, d))

newContactLinkCreds :: AgentClient -> RcvQueue -> Maybe CRClientData -> AM (ShortLinkCreds, C.SbKey)
newContactLinkCreds c rq clientData = do
  g <- asks random
  AgentConfig {smpClientVRange = vr, smpAgentVRange} <- asks config
  sigKeys@(_, privSigKey) <- atomically $ C.generateKeyPair @'C.Ed25519 g
  let qUri = SMPQueueUri vr $ (rcvSMPQueueAddress rq) {queueMode = Just QMContact}
      connReq = CRContactUri (ConnReqUriData SSSimplex smpAgentVRange [qUri] clientData) Nothing
      (linkKey, fixedData) = SL.encodeSignFixedData sigKeys smpAgentVRange connReq Nothing
      (linkId, k) = SL.contactShortLinkKdf linkKey
  encFixedData <- liftError id $ SL.encryptFixedData g k fixedData
  let slCreds = ShortLinkCreds linkId linkKey privSigKey Nothing encFixedData
  withStore' c $ \db -> updateShortLinkCreds db rq slCreds
  pure (slCreds, k)

prepareInvLinkData :: RcvQueue -> UserConnLinkData 'CMInvitation -> AM (RcvQueue, SMP.LinkId, ConnShortLink 'CMInvitation, QueueLinkData)
prepareInvLinkData rq@RcvQueue {shortLink} ud = case shortLink of
  Just ShortLinkCreds {shortLinkId, shortLinkKey, linkPrivSigKey, linkEncFixedData} -> do
    g <- asks random
    AgentConfig {smpAgentVRange} <- asks config
    let k = SL.invShortLinkKdf shortLinkKey
    d <- liftError id $ SL.encryptUserData g k $ SL.encodeSignUserData SCMInvitation linkPrivSigKey smpAgentVRange ud
    let sl = CSLInvitation SLSServer (qServer rq) shortLinkId shortLinkKey
    pure (rq, shortLinkId, sl, (linkEncFixedData, d))
  Nothing -> throwE $ CMD PROHIBITED "setConnShortLink: no ShortLinkCreds in invitation"

prepareConnShortLink' :: AgentClient -> ConnId -> Maybe CRClientData -> AM (ConnShortLink 'CMContact)
prepareConnShortLink' c connId clientData =
  withConnLock c connId "prepareConnShortLink" $
    withStore c (`getConn` connId) >>= \case
      SomeConn _ (ContactConnection _ rq@RcvQueue {shortLink}) ->
        CSLContact SLSServer CCTContact (qServer rq) . shortLinkKey <$> maybe (fst <$> newContactLinkCreds c rq clientData) pure shortLink
      _ -> throwE $ CMD PROHIBITED "prepareConnShortLink: not contact address"

deleteConnShortLink' :: AgentClient -> NetworkRequestMode -> ConnId -> SConnectionMode c -> AM ()
deleteConnShortLink' c nm connId cMode =
  withConnLock c connId "deleteConnShortLink" $ do
    SomeConn _ conn <- withStore c (`getConn` connId)
    case (conn, cMode) of
      (ContactConnection _ rq, SCMContact) -> deleteQueueLink c nm rq
      (RcvConnection _ rq, SCMInvitation) -> deleteQueueLink c nm rq
      _ -> throwE $ CMD PROHIBITED "deleteConnShortLink: not contact address"

getConnLinkPrivKey' :: AgentClient -> ConnId -> AM (Maybe C.PrivateKeyEd25519)
getConnLinkPrivKey' c connId = do
  SomeConn _ conn <- withStore c (`getConn` connId)
  pure $ case conn of
    ContactConnection _ rq -> linkPrivSigKey <$> shortLink rq
    RcvConnection _ rq -> linkPrivSigKey <$> shortLink rq
    _ -> Nothing

-- TODO [short links] remove 1-time invitation data and link ID from the server after the message is sent.
getConnShortLink' :: forall c. AgentClient -> NetworkRequestMode -> UserId -> ConnShortLink c -> AM (FixedLinkData c, ConnLinkData c, ConnectionRequestUri c)
getConnShortLink' c nm userId = \case
  CSLInvitation _ srv linkId linkKey -> do
    g <- asks random
    C.AuthAlg a <- asks $ sndAuthAlg . config
    invLink <- withStore' c $ \db -> do
      getInvShortLink db srv linkId >>= \case
        Just sl@InvShortLink {linkKey = lk} | linkKey == lk -> pure sl
        _ -> do
          sndPrivateKey <- atomically $ C.generatePrivateAuthKey a g
          let sl = InvShortLink {server = srv, linkId, linkKey, sndPrivateKey, sndId = Nothing}
          createInvShortLink db sl
          pure sl
    let k = SL.invShortLinkKdf linkKey
    ld@(sndId, _) <- secureGetQueueLink c nm userId invLink
    withStore' c $ \db -> setInvShortLinkSndId db invLink sndId
    decryptData srv linkKey k ld
  CSLContact _ _ srv linkKey -> do
    let (linkId, k) = SL.contactShortLinkKdf linkKey
    ld <- getQueueLink c nm userId srv linkId
    decryptData srv linkKey k ld
  where
    decryptData :: ConnectionModeI c => SMPServer -> LinkKey -> C.SbKey -> (SMP.SenderId, QueueLinkData) -> AM (FixedLinkData c, ConnLinkData c, ConnectionRequestUri c)
    decryptData srv linkKey k (sndId, d) = do
      (fd0, clData) <- liftEither $ SL.decryptLinkData @c linkKey k d
      let crData = case linkConnReq fd0 of
            BCRInvitationUri crd _ -> crd
            BCRContactUri crd -> crd
          (srv', sndId') = qAddress $ L.head $ crSmpQueues crData
      unless (srv `sameSrvHost` srv' && sndId == sndId') $ throwE $ AGENT $ A_LINK "different address"
      let fd = if srv' == srv then fd0 else updateConnReqServer srv fd0
          connReq = case (linkConnReq fd, clData) of
            (BCRInvitationUri crd e2eParams, _) -> CRInvitationUri crd e2eParams
            (BCRContactUri crd, ContactLinkData _ UserContactData {ratchetKeys}) -> CRContactUri crd ratchetKeys
      pure (fd, clData, connReq)
    sameSrvHost ProtocolServer {host = h :| _} ProtocolServer {host = hs} = h `elem` hs
    updateConnReqServer :: SMPServer -> FixedLinkData c -> FixedLinkData c
    updateConnReqServer srv fd =
      let connReq' = case linkConnReq fd of
            BCRInvitationUri crData e2eParams -> BCRInvitationUri (updateQueues crData) e2eParams
            BCRContactUri crData -> BCRContactUri $ updateQueues crData
       in fd {linkConnReq = connReq'}
      where
        updateQueues crData@(ConnReqUriData {crSmpQueues = SMPQueueUri vr addr :| qs}) =
          crData {crSmpQueues = SMPQueueUri vr addr {smpServer = srv} :| qs}

deleteLocalInvShortLink' :: AgentClient -> ConnShortLink 'CMInvitation -> AM ()
deleteLocalInvShortLink' c (CSLInvitation _ srv linkId _) = withStore' c $ \db -> deleteInvShortLink db srv linkId

resolveSimplexName' :: AgentClient -> NetworkRequestMode -> UserId -> SimplexDomain -> AM NameResponse
resolveSimplexName' c nm userId domain = do
  resolverSrv <- getNextNameServer c userId
  resolveName c nm userId resolverSrv domain

changeConnectionUser' :: AgentClient -> UserId -> ConnId -> UserId -> AM ()
changeConnectionUser' c oldUserId connId newUserId = do
  SomeConn _ conn <- withStore c (`getConn` connId)
  case conn of
    NewConnection {} -> updateConn
    RcvConnection {} -> updateConn
    _ -> throwE $ CMD PROHIBITED "changeConnectionUser: established connection"
  where
    updateConn = withStore' c $ \db -> setConnUserId db oldUserId connId newUserId

newRcvConnSrv :: forall c. ConnectionModeI c => AgentClient -> NetworkRequestMode -> UserId -> ConnId -> Bool -> SConnectionMode c -> Maybe (UserConnLinkData c) -> Maybe CRClientData -> CR.InitialKeys -> UseRatchetKeys -> SubscriptionMode -> SMPServerWithAuth -> AM (CreatedConnLink c)
newRcvConnSrv c nm userId connId enableNtfs cMode userLinkData_ clientData pqInitKeys useDR subMode srvWithAuth@(ProtoServerWithAuth srv _) = do
  addrKeys_ <- case cMode of
    SCMContact | useDR -> Just <$> newAddressRatchetKeys c connId pqInitKeys
    _ -> pure Nothing
  e2eKeys <- atomically . C.generateKeyPair =<< asks random
  case userLinkData_ of
    Just d -> do
      (nonce, qUri, cReq, qd) <- prepareLinkData addrKeys_ (setLinkDataRatchetKeys addrKeys_ d) $ fst e2eKeys
      (rq, qUri') <- createRcvQueue c nm userId connId srvWithAuth enableNtfs subMode (Just nonce) qd e2eKeys
      connReqWithShortLink pqInitKeys qUri cReq qUri' rq
    Nothing -> do
      let qd = case cMode of SCMContact -> CQRContact Nothing; SCMInvitation -> CQRMessaging Nothing
      (_rq, qUri) <- createRcvQueue c nm userId connId srvWithAuth enableNtfs subMode Nothing qd e2eKeys
      cReq <- createConnReq addrKeys_ qUri
      pure $ CCLink cReq Nothing
  where
    createConnReq :: Maybe AddressRatchetKeys -> SMPQueueUri -> AM (ConnectionRequestUri c)
    createConnReq addrKeys_ qUri = do
      AgentConfig {smpAgentVRange, e2eEncryptVRange} <- asks config
      let crData = ConnReqUriData SSSimplex smpAgentVRange [qUri] clientData
      case cMode of
        SCMContact -> pure $ CRContactUri crData addrKeys_
        SCMInvitation -> do
          g <- asks random
          let pqEnc = CR.initialPQEncryption (isJust userLinkData_) pqInitKeys
          e2eRcvParams <- withStore' c $ \db -> do
            lockConnForUpdate db connId
            getRatchetX3dhKeys db connId >>= \case
              Right keys -> pure $ CR.mkRcvE2ERatchetParams (maxVersion e2eEncryptVRange) keys
              Left _ -> do
                (pks, e2eRcvParams) <- CR.generateRcvE2EParams g (maxVersion e2eEncryptVRange) pqEnc
                e2eRcvParams <$ createRatchetX3dhKeys db connId pks
          pure $ CRInvitationUri crData $ toVersionRangeT e2eRcvParams e2eEncryptVRange
    setLinkDataRatchetKeys :: Maybe AddressRatchetKeys -> UserConnLinkData c -> UserConnLinkData c
    setLinkDataRatchetKeys ks = \case
      UserContactLinkData ucd -> UserContactLinkData ucd {ratchetKeys = ks}
      d@UserInvLinkData {} -> d
    prepareLinkData :: Maybe AddressRatchetKeys -> UserConnLinkData c -> C.PublicKeyX25519 -> AM (C.CbNonce, SMPQueueUri, ConnectionRequestUri c, ClntQueueReqData)
    prepareLinkData addrKeys_ userLinkData e2eDhKey = do
      g <- asks random
      nonce@(C.CbNonce corrId) <- atomically $ C.randomCbNonce g
      sigKeys@(_, privSigKey) <- atomically $ C.generateKeyPair @'C.Ed25519 g
      AgentConfig {smpClientVRange = vr, smpAgentVRange} <- asks config
      -- the remaining 24 bytes are reserved, possibly for notifier ID in the new notifications protocol
      let sndId = SMP.EntityId $ B.take 24 $ C.sha3_384 corrId
          qm = case cMode of SCMContact -> QMContact; SCMInvitation -> QMMessaging
          qUri = SMPQueueUri vr $ SMPQueueAddress srv sndId e2eDhKey (Just qm)
      connReq <- createConnReq addrKeys_ qUri
      let (linkKey, linkData) = SL.encodeSignLinkData sigKeys smpAgentVRange connReq Nothing userLinkData
      qd <- case cMode of
        SCMContact -> encryptContactLinkData g privSigKey linkKey sndId linkData
        SCMInvitation -> do
          let k = SL.invShortLinkKdf linkKey
          srvData <- liftError id $ SL.encryptLinkData g k linkData
          pure $ CQRMessaging $ Just CQRData {linkKey, privSigKey, srvReq = (sndId, srvData)}
      pure (nonce, qUri, connReq, qd)

connReqWithShortLink :: CR.InitialKeys -> SMPQueueUri -> ConnectionRequestUri c -> SMPQueueUri -> RcvQueue -> AM (CreatedConnLink c)
connReqWithShortLink pqInitKeys qUri cReq qUri' RcvQueue {server = srv, shortLink} = case shortLink of
  Just ShortLinkCreds {shortLinkId, shortLinkKey}
    | qUri == qUri' -> pure $ case cReq of
        CRContactUri _ _ -> CCLink cReq $ Just $ CSLContact SLSServer CCTContact srv shortLinkKey
        CRInvitationUri crData (CR.E2ERatchetParamsUri vr k1 k2 _) ->
          let cReq' = case pqInitKeys of
                CR.IKPQOn -> CRInvitationUri crData $ CR.E2ERatchetParamsUri vr k1 k2 Nothing -- remove PQ keys
                _ -> cReq -- either PQ is disabled, or disabled for initial request because there is no short link
           in CCLink cReq' $ Just $ CSLInvitation SLSServer srv shortLinkId shortLinkKey
    | otherwise -> throwE $ INTERNAL "different rcv queue address"
  Nothing -> throwE $ INTERNAL "no short link credentials"

newQueueNtfServer :: AM (Maybe NtfServer)
newQueueNtfServer = fmap ntfServer_ . readTVarIO . ntfTkn =<< asks ntfSupervisor
  where
    ntfServer_ = \case
      Just tkn@NtfToken {ntfServer} | instantNotifications tkn -> Just ntfServer
      _ -> Nothing

newQueueNtfSubscription :: AgentClient -> RcvQueue -> NtfServer -> AM ()
newQueueNtfSubscription c RcvQueue {userId, connId, server, clientNtfCreds} ntfServer = do
  forM_ clientNtfCreds $ \ClientNtfCreds {notifierId} -> do
    let sub = newNtfSubscription userId connId server (Just notifierId) ntfServer NASKey
    withStore c $ \db -> createNtfSubscription db sub (NSANtf NSACreate)
  ns <- asks ntfSupervisor
  liftIO $ sendNtfSubCommand ns (NSCCreate, [connId])

newConnToJoin :: forall c. AgentClient -> UserId -> ConnId -> Bool -> Maybe UTCTime -> ConnectionRequestUri c -> PQSupport -> AM (ConnId, ContactRequestBinding)
newConnToJoin c userId connId enableNtfs serviceRequestExpiresAt cReq pqSupport = case cReq of
  CRInvitationUri {} ->
    lift (compatibleInvitationUri cReq) >>= \case
      Just (_, Compatible e2eRcvParams, aVersion) -> create aVersion $ Right e2eRcvParams
      Nothing -> throwE $ AGENT A_VERSION
  CRContactUri {} ->
    lift (compatibleContactUri cReq) >>= \case
      Just (Compatible SMPQueueInfo {queueAddress = SMPQueueAddress {senderId}}, ratchet_, aVersion) ->
        create aVersion $ case ratchet_ of
          Just (_, Compatible e2eRcvParams) -> Right e2eRcvParams
          Nothing -> Left senderId
      Nothing -> throwE $ AGENT A_VERSION
  where
    create :: Compatible VersionSMPA -> Either SMP.SenderId (CR.RcvE2ERatchetParams 'C.X448) -> AM (ConnId, ContactRequestBinding)
    create (Compatible connAgentVersion) addrOrParams = do
      g <- asks random
      maxSupported <- asks $ maxVersion . e2eEncryptVRange . config
      let cData = ConnData {userId, connId, connAgentVersion, enableNtfs, lastExternalSndId = 0, deleted = False, ratchetSyncState = RSOk, pqSupport, serviceRequestExpiresAt}
      withStore c $ \db -> runExceptT $ do
        connId' <- ExceptT $ createNewConn db g cData SCMInvitation
        binding <- case addrOrParams of
          Right e2eRcvParams -> CRBRatchet . ratchetVerifyCodes . fst <$> createRatchet_ db g connId' maxSupported pqSupport e2eRcvParams
          Left senderId -> do
            let pqEnc = CR.initialPQEncryption False $ CR.joinContactInitialKeys pqSupport
            (pks, CR.E2ERatchetParams _ k1 k2 kem_) <- liftIO $ CR.generateRcvE2EParams g maxSupported pqEnc
            liftIO $ CRBRequest (requestCode k1 k2 kem_ senderId) <$ createRatchetX3dhKeys db connId' pks
        pure (connId', binding)

requestCode :: C.PublicKeyX448 -> C.PublicKeyX448 -> Maybe (CR.RKEMParams 'CR.RKSProposed) -> SMP.SenderId -> ByteString
requestCode k1 k2 kem_ sndId = C.sha256Hash $ smpEncode (k1, k2, kem_, sndId)

newConnToAccept :: AgentClient -> UserId -> ConnId -> Bool -> InvitationId -> PQSupport -> AM (ConnId, ContactRequestBinding)
newConnToAccept c userId connId enableNtfs invId pqSup = do
  Invitation {connReq} <- withStore c $ \db -> getInvitation db "newConnToAccept" invId
  case connReq of
    CRInvitation cReq -> newConnToJoin c userId connId enableNtfs Nothing cReq pqSup
    CRInvitationDR dr@DRInvitation {ratchetState} -> do
      ConnData {connId = connId'} <- newConnToAcceptDR c userId connId dr enableNtfs
      pure (connId', CRBRatchet $ ratchetVerifyCodes ratchetState)

newConnToAcceptDR :: AgentClient -> UserId -> ConnId -> DRInvitation -> Bool -> AM ConnData
newConnToAcceptDR c userId connId DRInvitation {ratchetState, agentVersion, pqSupport} enableNtfs = do
  g <- asks random
  let cData = ConnData {userId, connId, connAgentVersion = agentVersion, enableNtfs, lastExternalSndId = 0, deleted = False, ratchetSyncState = RSOk, pqSupport, serviceRequestExpiresAt = Nothing}
  withStore c $ \db ->
    createNewConn db g cData SCMInvitation $>>= \connId' -> Right (cData {connId = connId'} :: ConnData) <$ createRatchet db connId' ratchetState

joinConn :: AgentClient -> NetworkRequestMode -> UserId -> ConnId -> Bool -> ConnectionRequestUri c -> ConnInfo -> PQSupport -> SubscriptionMode -> AM SndQueueSecured
joinConn c nm userId connId enableNtfs cReq cInfo pqSupport subMode = do
  let crData = case cReq of
        CRInvitationUri d _ -> d
        CRContactUri d _ -> d
  srv <- getNextSMPServer c userId [qServer $ L.head $ crSmpQueues crData]
  joinConnSrv c nm userId connId enableNtfs cReq cInfo pqSupport subMode srv

startJoinInvitation :: AgentClient -> UserId -> ConnId -> Maybe SndQueue -> Bool -> ConnectionRequestUri 'CMInvitation -> PQSupport -> AM ((ConnData, SndQueue), (Maybe (CR.SndE2ERatchetParams 'C.X448), Maybe SMP.LinkId))
startJoinInvitation c userId connId sq_ enableNtfs cReqUri pqSupport =
  lift (compatibleInvitationUri cReqUri) >>= \case
    Just (qInfo, Compatible e2eRcvParams@(CR.E2ERatchetParams v _ _ _), Compatible connAgentVersion) -> do
      -- this case avoids re-generating queue keys and subsequent failure of SKEY that timed out
      -- e2ePubKey is always present, it's Maybe historically
      g <- asks random
      maxSupported <- asks $ maxVersion . e2eEncryptVRange . config
      let cData = ConnData {userId, connId, connAgentVersion, enableNtfs, lastExternalSndId = 0, deleted = False, ratchetSyncState = RSOk, pqSupport, serviceRequestExpiresAt = Nothing}
      case sq_ of
        Just sq@SndQueue {e2ePubKey = Just _k} -> do
          e2eSndParams <- withStore c $ \db -> do
            lockConnForUpdate db connId
            getSndRatchet db connId v >>= \case
              Right r -> pure $ Right $ snd r
              Left e -> do
                nonBlockingWriteTBQueue (subQ c) ("", connId, AEvt SAEConn (ERR $ INTERNAL $ "no snd ratchet " <> show e))
                runExceptT $ snd <$> createRatchet_ db g connId maxSupported pqSupport e2eRcvParams
          let Compatible SMPQueueInfo {clientVersion} = qInfo
          pure ((cData, (sq :: SndQueue) {smpClientVersion = clientVersion}), (Just e2eSndParams, Nothing))
        _ -> do
          let Compatible SMPQueueInfo {queueAddress = SMPQueueAddress {smpServer, senderId}} = qInfo
          invLink_ <- withStore' c $ \db -> getInvShortLinkKeys db smpServer senderId
          let lnkId_ = fst <$> invLink_
              sndKey_ = snd <$> invLink_
          (q, _) <- lift $ newSndQueue userId "" qInfo sndKey_
          withStore c $ \db -> runExceptT $ do
            liftIO $ lockConnForUpdate db connId
            (_, e2eSndParams) <- liftIO (getSndRatchet db connId v) >>= either (const $ createRatchet_ db g connId maxSupported pqSupport e2eRcvParams) pure
            sq' <- maybe (ExceptT $ updateNewConnSnd db connId q) pure sq_
            pure ((cData, sq'), (Just e2eSndParams, lnkId_))
    Nothing -> throwE $ AGENT A_VERSION

createRatchet_ :: DB.Connection -> TVar ChaChaDRG -> ConnId -> CR.VersionE2E -> PQSupport -> CR.RcvE2ERatchetParams 'C.X448 -> ExceptT StoreError IO (CR.RatchetX448, CR.SndE2ERatchetParams 'C.X448)
createRatchet_ db g connId maxSupported pqSupport e2eRcvParams@(CR.E2ERatchetParams v _ rcDHRr kem_) = do
  (pks, e2eSndParams) <- liftIO $ CR.generateSndE2EParams g v (CR.replyKEM_ kem_ pqSupport)
  (_, rcDHRs) <- atomically $ C.generateKeyPair g
  rcParams <- liftEitherWith (SEAgentError . cryptoError) $ CR.pqX3dhSnd pks e2eRcvParams
  let rcVs = CR.RatchetVersions {current = v, maxSupported}
      rc = CR.initSndRatchet rcVs rcDHRr rcDHRs rcParams
  liftIO $ createSndRatchet db connId rc e2eSndParams
  pure (rc, e2eSndParams)

startJoinInvitationDR :: AgentClient -> UserId -> ConnData -> DRInvitation -> AM SndQueue
startJoinInvitationDR c userId ConnData {connId} DRInvitation {ratchetState, replyQueue} = do
  clientVRange <- asks $ smpClientVRange . config
  qInfo <- maybe (throwE $ AGENT A_VERSION) pure $ replyQueue `proveCompatible` clientVRange
  (q, _) <- lift $ newSndQueue userId connId qInfo Nothing
  withStore c $ \db -> runExceptT $ do
    sq <- ExceptT $ updateNewConnSnd db connId q
    sq <$ liftIO (createRatchet db connId ratchetState)

connRequestAgentVersion :: AgentClient -> ConnectionRequestUri c -> IO (Maybe VersionSMPA)
connRequestAgentVersion c cReq = withAgentEnv' c $ case cReq of
  CRInvitationUri {} -> aVersion <$$> compatibleInvitationUri cReq
  CRContactUri {} -> aVersion <$$> compatibleContactUri cReq
  where
    aVersion :: (Compatible SMPQueueInfo, r, Compatible VersionSMPA) -> VersionSMPA
    aVersion (_, _, Compatible agentV) = agentV

compatibleInvitationUri :: ConnectionRequestUri 'CMInvitation -> AM' (Maybe (Compatible SMPQueueInfo, Compatible (CR.RcvE2ERatchetParams 'C.X448), Compatible VersionSMPA))
compatibleInvitationUri (CRInvitationUri ConnReqUriData {crAgentVRange, crSmpQueues = (qUri :| _)} e2eRcvParamsUri) = do
  AgentConfig {smpClientVRange, smpAgentVRange, e2eEncryptVRange} <- asks config
  pure $
    (,,)
      <$> (qUri `compatibleVersion` smpClientVRange)
      <*> (e2eRcvParamsUri `compatibleVersion` e2eEncryptVRange)
      <*> (crAgentVRange `compatibleVersion` smpAgentVRange)

compatibleContactUri :: ConnectionRequestUri 'CMContact -> AM' (Maybe (Compatible SMPQueueInfo, Maybe (RatchetKeyId, Compatible (CR.RcvE2ERatchetParams 'C.X448)), Compatible VersionSMPA))
compatibleContactUri (CRContactUri ConnReqUriData {crAgentVRange, crSmpQueues = (qUri :| _)} addrKeys_) = do
  AgentConfig {smpClientVRange, smpAgentVRange, e2eEncryptVRange} <- asks config
  pure $
    (,,)
      <$> (qUri `compatibleVersion` smpClientVRange)
      <*> compatibleRatchetKeys e2eEncryptVRange
      <*> (crAgentVRange `compatibleVersion` smpAgentVRange)
  where
    compatibleRatchetKeys e2eVR = case addrKeys_ of
      Nothing -> Just Nothing
      Just (ratchetKeyId, e2eRcvParams) ->
        Just . (ratchetKeyId,) <$> (e2eRcvParams `compatibleVersion` e2eVR)

joinConnSrv :: AgentClient -> NetworkRequestMode -> UserId -> ConnId -> Bool -> ConnectionRequestUri c -> ConnInfo -> PQSupport -> SubscriptionMode -> SMPServerWithAuth -> AM SndQueueSecured
joinConnSrv c nm userId connId enableNtfs cReq cInfo pqSup subMode srv =
  joinConnSrv' c nm userId connId enableNtfs cReq cInfo pqSup subMode srv $ \replyQInfo _ -> AgentConnInfoReply (replyQInfo :| []) cInfo

joinConnSrv' :: AgentClient -> NetworkRequestMode -> UserId -> ConnId -> Bool -> ConnectionRequestUri c -> ConnInfo -> PQSupport -> SubscriptionMode -> SMPServerWithAuth -> (SMPQueueInfo -> ByteString -> AgentMessage) -> AM SndQueueSecured
joinConnSrv' c nm userId connId enableNtfs inv@CRInvitationUri {} cInfo pqSup subMode srv _mkInner =
  withInvLock c (strEncode inv) "joinConnSrv" $ do
    SomeConn cType conn <- withStore c (`getConn` connId)
    case conn of
      NewConnection _ -> doJoin Nothing Nothing
      SndConnection _ sq -> doJoin Nothing (Just sq)
      DuplexConnection _ (rq@RcvQueue {status = New} :| _) (sq@SndQueue {status = sqStatus} :| _)
        | sqStatus == New || sqStatus == Secured -> doJoin (Just rq) (Just sq)
      _ -> throwE $ CMD PROHIBITED $ "joinConnSrv: bad connection " <> show cType
  where
    doJoin :: Maybe RcvQueue -> Maybe SndQueue -> AM SndQueueSecured
    doJoin rq_ sq_ = do
      ((cData, sq), (e2eSndParams, lnkId_)) <- startJoinInvitation c userId connId sq_ enableNtfs inv pqSup
      secureConfirmQueue c nm cData rq_ sq srv cInfo e2eSndParams subMode
        >>= (mapM_ (delInvSL c connId srv) lnkId_ $>)
joinConnSrv' c nm userId connId enableNtfs cReqUri@CRContactUri {} cInfo pqSupport subMode srv mkInner =
  lift (compatibleContactUri cReqUri) >>= \case
    Just (qInfo, ratchet_, Compatible v) ->
      withInvLock c (strEncode cReqUri) "joinConnSrv" $ do
        SomeConn cType conn <- withStore c (`getConn` connId)
        envelope <- case ratchet_ of
          Nothing -> do
            let pqInitKeys = CR.joinContactInitialKeys pqSupport
            CCLink cReq _ <- case conn of
              NewConnection _ -> newRcvConnSrv c NRMBackground userId connId enableNtfs SCMInvitation Nothing Nothing pqInitKeys False subMode srv
              RcvConnection _ rq -> mkJoinInvitation rq pqInitKeys
              _ -> throwE $ CMD PROHIBITED $ "joinConnSrv: bad connection " <> show cType
            pure AgentInvitation {agentVersion = v, connReq = cReq, connInfo = cInfo}
          Just (ratchetKeyId, Compatible e2eParams@(CR.E2ERatchetParams e2eV _ _ _)) -> do
            g <- asks random
            e2eVR <- asks $ e2eEncryptVRange . config
            let maxV = maxVersion e2eVR
            rq <- case conn of
              NewConnection _ -> do
                e2eKeys <- atomically $ C.generateKeyPair g
                fst <$> createRcvQueue c NRMBackground userId connId srv enableNtfs subMode Nothing (CQRMessaging Nothing) e2eKeys
              RcvConnection _ rq -> pure rq
              _ -> throwE $ CMD PROHIBITED $ "joinConnSrv: bad connection " <> show cType
            let RcvQueue {smpClientVersion = rqV} = rq
                cData = (toConnData conn) {pqSupport} :: ConnData
                replyQInfo = SMPQueueInfo rqV (rcvSMPQueueAddress rq)
            (e2eSndParams, encConnInfo) <- withStore c $ \db -> runExceptT $ do
              liftIO $ lockConnForUpdate db connId
              (rc, e2eSndParams) <- liftIO (getSndRatchet db connId e2eV) >>= either (const $ createRatchet_ db g connId maxV pqSupport e2eParams) pure
              liftIO $ setConnPQSupport db connId pqSupport
              let sndReply = mkInner replyQInfo (serviceReqBinding rc)
              encConnInfo <- fst <$> agentRatchetEncrypt db cData (smpEncode sndReply) e2eEncConnInfoLength (Just $ CR.pqSupportToEnc pqSupport) maxV
              pure (e2eSndParams, encConnInfo)
            pure AgentContactRequest {agentVersion = v, e2eSndParams, ratchetKeyId, encConnInfo}
        void $ sendInvitation c nm userId connId qInfo envelope
        pure False
      where
        mkJoinInvitation rq pqInitKeys = do
          g <- asks random
          AgentConfig {smpClientVRange = vr, smpAgentVRange, e2eEncryptVRange = e2eVR} <- asks config
          let qUri = SMPQueueUri vr $ (rcvSMPQueueAddress rq) {queueMode = Just QMMessaging}
              crData = ConnReqUriData SSSimplex smpAgentVRange [qUri] Nothing
          e2eRcvParams <- withStore' c $ \db -> do
            lockConnForUpdate db connId
            getRatchetX3dhKeys db connId >>= \case
              Right keys -> pure $ CR.mkRcvE2ERatchetParams (maxVersion e2eVR) keys
              Left e -> do
                nonBlockingWriteTBQueue (subQ c) ("", connId, AEvt SAEConn (ERR $ INTERNAL $ "no rcv ratchet " <> show e))
                let pqEnc = CR.initialPQEncryption False pqInitKeys
                (pks, e2eRcvParams) <- liftIO $ CR.generateRcvE2EParams g (maxVersion e2eVR) pqEnc
                createRatchetX3dhKeys db connId pks
                pure e2eRcvParams
          let cReq = CRInvitationUri crData $ toVersionRangeT e2eRcvParams e2eVR
          pure $ CCLink cReq Nothing
    Nothing -> throwE $ AGENT A_VERSION

delInvSL :: AgentClient -> ConnId -> SMPServerWithAuth -> SMP.LinkId -> AM ()
delInvSL c connId srv lnkId =
  withStore' c (\db -> deleteInvShortLink db (protoServer srv) lnkId) `catchE` \e ->
    liftIO $ nonBlockingWriteTBQueue (subQ c) ("", connId, AEvt SAEConn (ERR $ INTERNAL $ "error deleting short link " <> show e))

joinConnSrvAsync :: AgentClient -> AsyncCmdId -> ConnId -> (ConnData -> Maybe SndQueue -> AM (SndQueue, (Maybe (CR.SndE2ERatchetParams 'C.X448), Maybe SMP.LinkId))) -> ConnInfo -> SubscriptionMode -> SMPServerWithAuth -> AM SndQueueSecured
joinConnSrvAsync c cmdId connId startJoin cInfo subMode srv = do
  SomeConn cType conn <- withStore c (`getConn` connId)
  let cData = toConnData conn
  case conn of
    NewConnection _ -> doJoin cData Nothing Nothing
    SndConnection _ sq -> doJoin cData Nothing (Just sq)
    -- this branch should never be reached with async flow because once receive queue is created,
    -- there are not more failure points (sending confirmation is asynchronous)
    DuplexConnection _ (rq@RcvQueue {status = New} :| _) (sq@SndQueue {status = sqStatus} :| _)
      | sqStatus == New || sqStatus == Secured -> doJoin cData (Just rq) (Just sq)
    _ -> throwE $ CMD PROHIBITED $ "joinConnSrvAsync: bad connection " <> show cType
  where
    doJoin :: ConnData -> Maybe RcvQueue -> Maybe SndQueue -> AM SndQueueSecured
    doJoin cData rq_ sq_ = do
      (sq, (e2eSndParams, lnkId_)) <- startJoin cData sq_
      secureConfirmQueueAsync c cmdId cData rq_ sq srv cInfo e2eSndParams subMode
        >>= (mapM_ (delInvSL c connId srv) lnkId_ $>)

createReplyQueue :: AgentClient -> NetworkRequestMode -> ConnData -> SndQueue -> SubscriptionMode -> SMPServerWithAuth -> AM SMPQueueInfo
createReplyQueue c nm ConnData {userId, connId, enableNtfs} SndQueue {smpClientVersion} subMode srv = do
  ntfServer_ <- if enableNtfs then newQueueNtfServer else pure Nothing
  (rq, qUri, tSess, sessId, serviceId_) <- newRcvQueue c nm userId connId srv (versionToRange smpClientVersion) SCMInvitation (isJust ntfServer_) subMode
  incSMPServerStat c userId (qServer rq) connCreated
  let qInfo = toVersionT qUri smpClientVersion
  rq' <- withStore c $ \db -> upgradeSndConnToDuplex db connId rq subMode
  lift . when (subMode == SMSubscribe) $ addNewQueueSubscription c rq' tSess sessId serviceId_
  mapM_ (newQueueNtfSubscription c rq') ntfServer_
  pure qInfo

-- | Approve confirmation (LET command) in Reader monad
allowConnection' :: AgentClient -> Maybe AsyncCmdId -> ConnId -> ConfirmationId -> ConnInfo -> AM ()
allowConnection' c cmdId_ connId confId ownConnInfo = withConnLock c connId "allowConnection" $ do
  withStore c (`getConn` connId) >>= \case
    SomeConn _ (RcvConnection _ RcvQueue {server, rcvId}) -> do
      withStore c $ \db -> runExceptT $ do
        AcceptedConfirmation {senderConf = SMPConfirmation {senderKey}} <- ExceptT $ acceptConfirmation db confId ownConnInfo
        ExceptT $ createCommand db "" connId (Just server) $ AInternalCommand $ ICAllowSecure rcvId senderKey
        liftIO $ mapM_ (deleteCommand db) cmdId_
      lift . void $ getAsyncCmdWorker True c connId (Just server)
    _ -> throwE $ CMD PROHIBITED "allowConnection"

-- | Accept contact (ACPT command) in Reader monad
acceptContact' :: AgentClient -> NetworkRequestMode -> UserId -> ConnId -> Bool -> InvitationId -> ConnInfo -> PQSupport -> SubscriptionMode -> AM SndQueueSecured
acceptContact' c nm userId connId enableNtfs invId ownConnInfo pqSupport subMode = withConnLock c connId "acceptContact" $ do
  Invitation {connReq} <- withStore c $ \db -> getInvitation db "acceptContact'" invId
  r <- case connReq of
    CRInvitation cReq -> joinConn c nm userId connId enableNtfs cReq ownConnInfo pqSupport subMode
    CRInvitationDR dr@DRInvitation {replyQueue} -> do
      srv <- getNextSMPServer c userId [qServer replyQueue]
      SomeConn cType conn <- withStore c (`getConn` connId)
      let cData = toConnData conn
          doJoin rq_ sq_ = do
            sq <- maybe (startJoinInvitationDR c userId cData dr) pure sq_
            secureConfirmQueue c nm cData rq_ sq srv ownConnInfo Nothing subMode
      case conn of
        NewConnection _ -> doJoin Nothing Nothing
        SndConnection _ sq -> doJoin Nothing (Just sq)
        DuplexConnection _ (rq@RcvQueue {status = New} :| _) (sq@SndQueue {status = sqStatus} :| _)
          | sqStatus == New || sqStatus == Secured -> doJoin (Just rq) (Just sq)
        _ -> throwE $ CMD PROHIBITED $ "acceptContact: bad connection " <> show cType
  withStore' c (`deleteInvitation` invId)
  pure r

rejectContact' :: AgentClient -> NetworkRequestMode -> UserId -> InvitationId -> Maybe ByteString -> AM ()
rejectContact' c = rejectRequest_ c False . sendReplySync c

rejectContactAsync' :: AgentClient -> ACorrId -> UserId -> InvitationId -> Maybe ByteString -> AM ()
rejectContactAsync' c = rejectRequest_ c False . sendReplyAsync c

rejectServiceRequest' :: AgentClient -> NetworkRequestMode -> UserId -> InvitationId -> Maybe ByteString -> AM ()
rejectServiceRequest' c = rejectRequest_ c True . sendReplySync c

rejectServiceRequestAsync' :: AgentClient -> ACorrId -> UserId -> InvitationId -> Maybe ByteString -> AM ()
rejectServiceRequestAsync' c = rejectRequest_ c True . sendReplyAsync c

rejectRequest_ :: AgentClient -> Bool -> ((ConnData, SndQueue) -> AM ()) -> UserId -> InvitationId -> Maybe ByteString -> AM ()
rejectRequest_ c serviceRequest sendReply userId invId reason_ = do
  inv <- getRequestInvitation c serviceRequest invId
  mapM_ ((sendReply =<<) . prepareReply c userId inv . AgentRejection) reason_
  withStore' c (`deleteInvitation` invId)

getRequestInvitation :: AgentClient -> Bool -> InvitationId -> AM Invitation
getRequestInvitation c serviceRequest' invId = do
  inv@Invitation {serviceRequest} <- withStore c $ \db -> getInvitation db "getRequestInvitation" invId
  when (serviceRequest' /= serviceRequest) $ throwE $ CMD PROHIBITED err
  pure inv
  where
    err = if serviceRequest' then "not a service request" else "unexpected service request"

sendServiceReply' :: AgentClient -> NetworkRequestMode -> UserId -> InvitationId -> MsgBody -> AM ConnId
sendServiceReply' c = replyRequest_ c . sendReplySync c

sendServiceReplyAsync' :: AgentClient -> ACorrId -> UserId -> InvitationId -> MsgBody -> AM ConnId
sendServiceReplyAsync' c = replyRequest_ c . sendReplyAsync c

replyRequest_ :: AgentClient -> ((ConnData, SndQueue) -> AM ()) -> UserId -> InvitationId -> MsgBody -> AM ConnId
replyRequest_ c sendReply userId invId resp = do
  inv <- getRequestInvitation c True invId
  reply@(ConnData {connId}, _) <- prepareReply c userId inv $ AgentServiceResponse resp
  sendReply reply
  withStore' c (`deleteInvitation` invId)
  pure connId

sendReplySync :: AgentClient -> NetworkRequestMode -> (ConnData, SndQueue) -> AM ()
sendReplySync c nm (cData@ConnData {connId}, sq) =
  (void (agentSecureSndQueue c nm cData sq) >> lift (submitPendingMsg c sq))
    `allFinally` deleteConnectionAsync' c True connId

sendReplyAsync :: AgentClient -> ACorrId -> (ConnData, SndQueue) -> AM ()
sendReplyAsync c corrId (ConnData {connId}, sq) = enqueueCommand c corrId connId (Just $ qServer sq) $ AInternalCommand ICReplyDel

prepareReply :: AgentClient -> UserId -> Invitation -> AgentMessage -> AM (ConnData, SndQueue)
prepareReply c userId Invitation {invitationId, connReq, serviceRequest, createdAt} innerMsg = do
  when serviceRequest $ do
    now <- liftIO getCurrentTime
    responseTimeout <- asks $ serviceResponseTimeout . config
    when (diffUTCTime now createdAt > responseTimeout) $ do
      withStore' c (`deleteInvitation` invitationId)
      throwE $ AGENT $ A_SERVICE ASETimeout
  case connReq of
    CRInvitation _ -> throwE $ CMD PROHIBITED "prepareReply: connection has no double ratchet to send reply"
    CRInvitationDR dr -> do
      cData <- newConnToAcceptDR c userId "" dr False
      sq <- startJoinInvitationDR c userId cData dr
      storeConfirmation c Nothing cData sq Nothing innerMsg
      pure (cData, sq)

serviceReqBinding :: CR.Ratchet a -> ByteString
serviceReqBinding CR.Ratchet {rcAD = Str ad} = C.sha3_256 $ "SimpleXService" <> ad

signServiceReq :: Maybe C.PrivateKeyEd25519 -> ByteString -> MsgBody -> Maybe RequestSignature
signServiceReq signKey_ binding payload =
  (\pk -> RequestSignature (C.publicKey pk) (C.sign' pk (binding <> payload))) <$> signKey_

verifyServiceReq :: CR.Ratchet a -> MsgBody -> Maybe RequestSignature -> Either String (Maybe C.PublicKeyEd25519)
verifyServiceReq _ _ Nothing = Right Nothing
verifyServiceReq rc payload (Just (RequestSignature key sig))
  | C.verify' key sig (serviceReqBinding rc <> payload) = Right (Just key)
  | otherwise = Left "invalid service request signature"

sendServiceRequest' :: AgentClient -> NetworkRequestMode -> UserId -> ConnectionRequestUri 'CMContact -> Maybe NominalDiffTime -> Maybe C.PrivateKeyEd25519 -> MsgBody -> AM MsgBody
sendServiceRequest' c nm userId cReqUri@(CRContactUri crData _) timeout_ signKey_ payload =
  serviceRequest_ c userId cReqUri timeout_ $ \connId -> do
    srv <- getNextSMPServer c userId [qServer $ L.head $ crSmpQueues crData]
    void $ joinConnSrv' c nm userId connId False cReqUri payload PQSupportOn SMSubscribe srv $ \replyQInfo binding ->
      AgentServiceRequest (replyQInfo :| []) (signServiceReq signKey_ binding payload) payload

sendServiceRequestAsync' :: AgentClient -> UserId -> ConnectionRequestUri 'CMContact -> Maybe NominalDiffTime -> Maybe C.PrivateKeyEd25519 -> MsgBody -> AM MsgBody
sendServiceRequestAsync' c userId cReqUri timeout_ signKey_ payload =
  serviceRequest_ c userId cReqUri timeout_ $ \connId ->
    enqueueCommand c "" connId Nothing $ AClientCommand $ JOIN (JRServiceReq cReqUri PQSupportOn (C.StoredPrivateKey <$> signKey_)) SMSubscribe payload

serviceRequest_ :: AgentClient -> UserId -> ConnectionRequestUri 'CMContact -> Maybe NominalDiffTime -> (ConnId -> AM ()) -> AM MsgBody
serviceRequest_ c userId cReqUri@(CRContactUri _ addrKeys_) timeout_ doSend = do
  when (isNothing addrKeys_) $ throwE $ AGENT $ A_SERVICE ASENotDRAddress
  reqTimeout <- maybe (asks $ serviceRequestTimeout . config) pure timeout_
  expiresAt <- addUTCTime reqTimeout <$> liftIO getCurrentTime
  (connId, _) <- newConnToJoin c userId "" False (Just expiresAt) cReqUri PQSupportOn
  var <- atomically newEmptyTMVar
  atomically $ TM.insert connId var (serviceRequests c)
  r <- tryAllErrors $ do
    doSend connId
    liftIO $ do
      expired <- registerDelay $ round (reqTimeout * 1000000)
      atomically $ takeTMVar var `orElse` (readTVar expired >>= \e -> if e then pure (Left $ AGENT $ A_SERVICE ASETimeout) else retry)
  withConnLock c connId "serviceRequest_" $ do
    atomically $ TM.delete connId (serviceRequests c)
    deleteConnectionAsync' c True connId
  liftEither $ join r

syncConnections' :: AgentClient -> [UserId] -> [ConnId] -> AM (DatabaseDiff UserId, DatabaseDiff ConnId)
syncConnections' c userIds connIds = do
  r@(DatabaseDiff {extraIds = uIds}, DatabaseDiff {extraIds = cIds}) <- compareConnections' c userIds connIds
  forM_ uIds $ \uid -> deleteUser' c uid False
  deleteConnectionsAsync' c False cIds
  pure r

compareConnections' :: AgentClient -> [UserId] -> [ConnId] -> AM (DatabaseDiff UserId, DatabaseDiff ConnId)
compareConnections' c userIds connIds = do
  knownUserIds <- withStore' c getUserIds
  knownConnIds <- withStore' c getConnIds
  pure (databaseDiff userIds knownUserIds, databaseDiff connIds knownConnIds)

databaseDiff :: Ord a => [a] -> [a] -> DatabaseDiff a
databaseDiff passed known =
  let passedSet = S.fromList passed
      knownSet = S.fromList known
      missingIds = S.toList $ passedSet `S.difference` knownSet
      extraIds = S.toList $ knownSet `S.difference` passedSet
   in DatabaseDiff {missingIds, extraIds}

-- | Subscribe to receive connection messages (SUB command) in Reader monad
subscribeConnection' :: AgentClient -> ConnId -> AM ()
subscribeConnection' c connId = toConnResult connId =<< subscribeConnections' c [connId]
{-# INLINE subscribeConnection' #-}

toConnResult :: ConnId -> Map ConnId (Either AgentErrorType a) -> AM a
toConnResult connId rs = case M.lookup connId rs of
  Just (Right r) -> r <$ when (M.size rs > 1) (logError $ T.pack $ "too many results " <> show (M.size rs))
  Just (Left e) -> throwE e
  _ -> throwE $ INTERNAL $ "no result for connection " <> B.unpack connId

type QCmdResult = (QueueStatus, Either AgentErrorType ())

subscribeConnections' :: AgentClient -> [ConnId] -> AM (Map ConnId (Either AgentErrorType ()))
subscribeConnections' _ [] = pure M.empty
subscribeConnections' c connIds = do
  notHeld <- withStore' c getNotHeldConns
  let (notHeldIds, heldIds) = partition (`S.member` notHeld) connIds
      refused = M.fromList $ map (,Left $ CONN NOT_HELD "subscribeConnections") notHeldIds
  rs <- if null heldIds then pure M.empty else subscribeConnections_ c . zip heldIds =<< withStore' c (`getConnSubs` heldIds)
  pure $ rs `M.union` refused

subscribeConnections_ :: AgentClient -> [(ConnId, Either StoreError SomeConnSub)] -> AM (Map ConnId (Either AgentErrorType ()))
subscribeConnections_ c conns = do
  let (subRs, cs) = foldr partitionResultsConns ([], []) conns
  resumeDelivery cs
  resumeConnCmds c $ map fst cs
  -- queue/service association is handled in the client
  rcvRs <- lift $ connResults <$> subscribeQueues c False (concatMap rcvQueues cs)
  ns <- asks ntfSupervisor
  lift $ whenM (liftIO $ hasInstantNotifications ns) . void . forkIO . void $ sendNtfCreate ns rcvRs cs
  -- union is left-biased
  let rs = rcvRs `M.union` subRs
  notifyResultError rs
  pure rs
  where
    partitionResultsConns ::
      (ConnId, Either StoreError SomeConnSub) ->
      (Map ConnId (Either AgentErrorType ()), [(ConnId, SomeConnSub)]) ->
      (Map ConnId (Either AgentErrorType ()), [(ConnId, SomeConnSub)])
    partitionResultsConns (connId, conn_) (rs, cs) = case conn_ of
      Left e -> (M.insert connId (Left $ storeError e) rs, cs)
      Right c'@(SomeConn _ conn) -> case conn of
        DuplexConnection {} -> (rs, cs')
        SndConnection _ sq -> (M.insert connId (sndSubResult sq) rs, cs')
        RcvConnection _ _ -> (rs, cs')
        ContactConnection _ _ -> (rs, cs')
        NewConnection _ -> (M.insert connId (Right ()) rs, cs')
        where
          cs' = (connId, c') : cs
    sndSubResult :: SndQueue -> Either AgentErrorType ()
    sndSubResult SndQueue {status} = case status of
      Confirmed -> Right ()
      Active -> Left $ CONN SIMPLEX "subscribeConnections"
      _ -> Left $ INTERNAL "unexpected queue status"
    rcvQueues :: (ConnId, SomeConnSub) -> [RcvQueueSub]
    rcvQueues (_, SomeConn _ conn) = connRcvQueues conn
    connResults :: [(RcvQueueSub, Either AgentErrorType (Maybe SMP.ServiceId))] -> Map ConnId (Either AgentErrorType ())
    connResults = M.map snd . foldl' addResult M.empty
      where
        -- collects results by connection ID
        addResult :: Map ConnId QCmdResult -> (RcvQueueSub, Either AgentErrorType (Maybe SMP.ServiceId)) -> Map ConnId QCmdResult
        addResult rs (RcvQueueSub {connId, status}, r) = M.alter (combineRes (status, () <$ r)) connId rs
        -- combines two results for one connection, by using only Active queues (if there is at least one Active queue)
        combineRes :: QCmdResult -> Maybe QCmdResult -> Maybe QCmdResult
        combineRes r' (Just r) = Just $ if order r <= order r' then r else r'
        combineRes r' _ = Just r'
        order :: QCmdResult -> Int
        order (Active, Right _) = 1
        order (Active, _) = 2
        order (_, Right _) = 3
        order _ = 4
    sendNtfCreate :: NtfSupervisor -> Map ConnId (Either AgentErrorType ()) -> [(ConnId, SomeConnSub)] -> AM' ()
    sendNtfCreate ns rcvRs cs = do
      let oks = M.keysSet $ M.filter (either temporaryAgentError $ const True) rcvRs
          (csCreate, csDelete) = foldr (groupConnIds oks) ([], []) cs
      sendNtfCmd NSCCreate csCreate
      sendNtfCmd NSCSmpDelete csDelete
      where
        groupConnIds oks (connId, SomeConn _ conn) acc@(csCreate, csDelete)
          | connId `S.notMember` oks = acc
          | enableNtfs = (connId : csCreate, csDelete)
          | otherwise = (csCreate, connId : csDelete)
          where
            ConnData {enableNtfs} = toConnData conn
        sendNtfCmd cmd = mapM_ (\cids -> atomically $ writeTBQueue (ntfSubQ ns) (cmd, cids)) . L.nonEmpty
    resumeDelivery :: [(ConnId, SomeConnSub)] -> AM ()
    resumeDelivery conns' = do
      deliverTo <- S.fromList <$> withStore' c getConnectionsForDelivery
      let conns'' = filter ((`S.member` deliverTo) . fst) conns'
      lift $ mapM_ (mapM_ (resumeMsgDelivery c) . sndQueues) conns''
    sndQueues :: (ConnId, SomeConnSub) -> [SndQueue]
    sndQueues (_, SomeConn _ conn) = case conn of
      DuplexConnection _ _ sqs -> L.toList sqs
      SndConnection _ sq -> [sq]
      _ -> []
    notifyResultError :: Map ConnId (Either AgentErrorType ()) -> AM ()
    notifyResultError rs = do
      let actual = M.size rs
          expected = length conns
      when (actual /= expected) . atomically $
        writeTBQueue (subQ c) ("", "", AEvt SAEConn $ ERR $ INTERNAL $ "subscribeConnections result size: " <> show actual <> ", expected " <> show expected)

subscribeAllConnections' :: AgentClient -> Bool -> Maybe UserId -> AM ()
subscribeAllConnections' c onlyNeeded activeUserId_ = handleErr $ do
  -- before the subscriptions: they come before the messages that the router delivers now
  redeliverDeviceMsgs c
  userSrvs <- withStore' c (`getSubscriptionServers` onlyNeeded)
  unless (null userSrvs) $ do
    batchSize <- asks $ subsBatchSize . config
    let userSrvs' = case activeUserId_ of
          Just activeUserId -> sortOn (\(uId, _) -> if uId == activeUserId then 0 else 1 :: Int) userSrvs
          Nothing -> userSrvs
    useServices <- readTVarIO $ useClientServices c
    -- Service will be loaded for all user/server combinations:
    -- a) service is enabled for user ID and service record exists: subscription will be attempted,
    -- b) service is disabled and record exists: service record and all associations will be removed,
    -- c) service is disabled or no record: no subscription attempt.
    -- On successful service subscription, only unassociated queues will be subscribed.
    userSrvs2 <- withStore' c $ \db -> mapM (getService db useServices) userSrvs'
    userSrvs3 <- lift $ mapConcurrently subscribeService userSrvs2
    rs <- lift $ mapConcurrently (subscribeUserServer batchSize) userSrvs3
    let (errs, oks) = partitionEithers rs
    logInfo $ "subscribed " <> tshow (sum oks) <> " queues"
    forM_ (L.nonEmpty errs) $ notifySub c . ERRS . L.map ("",)
    withStore' c unsetQueuesToSubscribe
  resumeAllDelivery
  resumeAllCommands c
  -- grants made and not sent before the agent stopped
  resumeLeaseGrants' c
  where
    handleErr = (`catchAllErrors` \e -> notifySub' c "" (ERR e) >> throwE e)
    getService :: DB.Connection -> Map UserId Bool -> (UserId, SMPServer) -> IO ((UserId, SMPServer), Maybe ServiceSub)
    getService db useServices us@(userId, srv) =
      fmap (us,) $
        getSubscriptionService db userId srv >>= \case
          Just serviceSub -> case M.lookup userId useServices of
            Just True -> pure $ Just serviceSub
            _ -> Nothing <$ unassocUserServerRcvQueueSubs' db userId srv
          _ -> pure Nothing
    subscribeService :: ((UserId, SMPServer), Maybe ServiceSub) -> AM' ((UserId, SMPServer), ServiceAssoc)
    subscribeService (us@(userId, srv), serviceSub_) = fmap ((us,) . fromRight False) $
      tryAllErrors' $
        case serviceSub_ of
          Just serviceSub ->
            tryAllErrors (subscribeClientService c True userId srv serviceSub) >>= \case
              Right (ServiceSubResult e _) -> case e of
                Just SSErrorServiceId {} -> unassocQueues
                -- Possibly, we should always resubscribe all when expected is greater than subscribed
                Just SSErrorQueueCount {expectedQueueCount = n, subscribedQueueCount = n'} | n > 0 && n' == 0 -> unassocQueues
                _ -> pure True
              Left e -> do
                atomically $ writeTBQueue (subQ c) ("", "", AEvt SAEConn $ ERR e)
                if clientServiceError e
                  then False <$ withStore' c (\db -> unassocUserServerRcvQueueSubs' db userId srv)
                  else pure True
            where
              unassocQueues :: AM Bool
              unassocQueues = False <$ withStore' c (\db -> removeRcvServiceAssocs db userId srv)
          _ -> pure False
    subscribeUserServer :: Int -> ((UserId, SMPServer), ServiceAssoc) -> AM' (Either AgentErrorType Int)
    subscribeUserServer batchSize ((userId, srv), hasService) = tryAllErrors' $ loop 0 Nothing
      where
        loop !n cursor_ = do
          qs <- withStore' c $ \db -> getUserServerRcvQueueSubs db userId srv onlyNeeded hasService batchSize cursor_
          if null qs then pure n else do
            notHeld <- withStore' c getNotHeldConns
            lift $ subscribe $ filter (\RcvQueueSub {connId} -> connId `S.notMember` notHeld) qs
            let n' = n + length qs
                lastRcvId = Just $ queueId $ last qs
            if length qs < batchSize then pure n' else loop n' lastRcvId
        subscribe qs = do
          rs <- subscribeUserServerQueues c userId srv qs
          ns <- asks ntfSupervisor
          whenM (liftIO $ hasInstantNotifications ns) $ sendNtfCreate ns rs
    sendNtfCreate :: NtfSupervisor -> [(RcvQueueSub, Either AgentErrorType (Maybe SMP.ServiceId))] -> AM' ()
    sendNtfCreate ns rs = do
      let (csCreate, csDelete) = foldl' groupConnIds (S.empty, S.empty) rs
      sendNtfCmd NSCCreate csCreate
      sendNtfCmd NSCSmpDelete csDelete
      where
        groupConnIds acc@(!csCreate, !csDelete) (RcvQueueSub {connId, enableNtfs}, r) = case r of
          Left e
            | not (temporaryAgentError e) -> acc
          _
            | enableNtfs -> (S.insert connId csCreate, csDelete)
            | otherwise -> (csCreate, S.insert connId csDelete)
        sendNtfCmd cmd = mapM_ (\cIds -> atomically $ writeTBQueue (ntfSubQ ns) (cmd, cIds)) . L.nonEmpty . S.toList
    resumeAllDelivery :: AM ()
    resumeAllDelivery = do
      sqs <- withStore' c getAllSndQueuesForDelivery
      lift $ mapM_ (resumeMsgDelivery c) sqs

resubscribeConnection' :: AgentClient -> ConnId -> AM ()
resubscribeConnection' c connId = toConnResult connId =<< resubscribeConnections' c [connId]
{-# INLINE resubscribeConnection' #-}

resubscribeConnections' :: AgentClient -> [ConnId] -> AM (Map ConnId (Either AgentErrorType ()))
resubscribeConnections' _ [] = pure M.empty
resubscribeConnections' c connIds = do
  conns <- zip connIds <$> withStore' c (`getConnSubs` connIds)
  let r = M.fromList $ map (,Right ()) connIds
  conns' <- filterM (fmap not . isActiveConn . snd) conns
  -- union is left-biased, so results returned by subscribeConnections' take precedence
  (`M.union` r) <$> subscribeConnections_ c conns'
  where
    isActiveConn :: Either StoreError SomeConnSub -> AM Bool
    isActiveConn (Left _) = pure True -- to have results processed by subscribeConnections_
    isActiveConn (Right (SomeConn _ conn)) = case connRcvQueues conn of
      [] -> pure True
      rqs' -> anyM $ map (atomically . hasActiveSubscription c) rqs'

subscribeClientServices' :: AgentClient -> UserId -> AM (Map SMPServer (Either AgentErrorType ServiceSubResult))
subscribeClientServices' c userId =
  ifM useService subscribe $ throwError $ CMD PROHIBITED "no user service allowed"
  where
    useService = liftIO $ (Just True ==) <$> TM.lookupIO userId (useClientServices c)
    subscribe = do
      srvs <- withStore' c (`getClientServiceServers` userId)
      lift $ M.fromList <$> mapConcurrently (\(srv, serviceSub) -> fmap (srv,) $ tryAllErrors' $ subscribeClientService c False userId srv serviceSub) srvs

-- requesting messages sequentially, to reduce memory usage
getConnectionMessages' :: AgentClient -> NonEmpty ConnMsgReq -> AM' (NonEmpty (Either AgentErrorType (Maybe SMPMsgMeta)))
getConnectionMessages' c = mapM $ tryAllErrors' . getConnectionMessage
  where
    getConnectionMessage :: ConnMsgReq -> AM (Maybe SMPMsgMeta)
    getConnectionMessage (ConnMsgReq connId dbQueueId msgTs_) = do
      SomeConn _ conn <- withStore c (`getConn` connId)
      rq <- case conn of
        DuplexConnection _ (rq :| _) _ -> pure rq
        RcvConnection _ rq -> pure rq
        ContactConnection _ rq -> pure rq
        SndConnection _ _ -> throwE $ CONN SIMPLEX "getConnectionMessage"
        NewConnection _ -> throwE $ CMD PROHIBITED "getConnectionMessage: NewConnection"
      whenM (atomically $ hasActiveSubscription c rq) . throwE $ CMD PROHIBITED "getConnectionMessage: subscribed"
      msg_ <- getQueueMessage c rq `catchAllErrors` \e -> atomically (releaseGetLock c rq) >> throwError e
      when (isNothing msg_) $ do
        atomically $ releaseGetLock c rq
        forM_ msgTs_ $ \msgTs -> withStore' c $ \db -> setLastBrokerTs db connId (DBEntityId dbQueueId) msgTs
      pure msg_
{-# INLINE getConnectionMessages' #-}

getNotificationConns' :: AgentClient -> C.CbNonce -> ByteString -> AM (NonEmpty NotificationInfo)
getNotificationConns' c nonce encNtfInfo =
  withStore' c getActiveNtfToken >>= \case
    Just NtfToken {ntfDhSecret = Just dhSecret} -> do
      ntfData <- liftEither $ agentCbDecrypt dhSecret nonce encNtfInfo
      pnMsgs <- liftEither (parse pnMessagesP (INTERNAL "error parsing PNMessageData") ntfData)
      let (initNtfs, lastNtf) = (L.init pnMsgs, L.last pnMsgs)
      rs <-
        lift $ withStoreBatch c $ \db ->
          let initNtfInfos = map (getInitNtfInfo db) initNtfs
              lastNtfInfo = Just . fst <$$> getNtfInfo db lastNtf
           in initNtfInfos <> [lastNtfInfo]
      let (errs, ntfInfos_) = partitionEithers rs
      unless (null errs) $ logError $ "Error(s) loading notifications: " <> tshow errs
      case L.nonEmpty $ catMaybes ntfInfos_ of
        Just r -> pure r
        Nothing -> throwE $ INTERNAL "getNotificationConns: couldn't get conn info"
    _ -> throwE $ CMD PROHIBITED "getNotificationConns"
  where
    getNtfInfo :: DB.Connection -> PNMessageData -> IO (Either AgentErrorType (NotificationInfo, Maybe UTCTime))
    getNtfInfo db PNMessageData {smpQueue, ntfTs, nmsgNonce, encNMsgMeta} = runExceptT $ do
      (ntfConnId, ntfDbQueueId, rcvNtfDhSecret, lastBrokerTs_) <- liftError' storeError $ getNtfRcvQueue db smpQueue
      let ntfMsgMeta = eitherToMaybe $ smpDecode =<< first show (C.cbDecrypt rcvNtfDhSecret nmsgNonce encNMsgMeta)
          ntfInfo = NotificationInfo {ntfConnId, ntfDbQueueId, ntfTs, ntfMsgMeta}
      pure (ntfInfo, lastBrokerTs_)
    getInitNtfInfo :: DB.Connection -> PNMessageData -> IO (Either AgentErrorType (Maybe NotificationInfo))
    getInitNtfInfo db msgData = runExceptT $ do
      (ntfInfo, lastBrokerTs_) <- ExceptT $ getNtfInfo db msgData
      pure $ case ntfMsgMeta ntfInfo of
        Just SMP.NMsgMeta {msgTs}
          | maybe True (systemToUTCTime msgTs >) lastBrokerTs_ -> Just ntfInfo
        _ -> Nothing
{-# INLINE getNotificationConns' #-}

-- | Send message to the connection (SEND command) in Reader monad
sendMessage' :: AgentClient -> ConnId -> PQEncryption -> MsgFlags -> MsgBody -> AM (AgentMsgId, PQEncryption)
sendMessage' c connId pqEnc msgFlags msg = ExceptT $ runIdentity <$> sendMessagesB_ c (Identity (Right (connId, pqEnc, msgFlags, vrValue msg))) (S.singleton connId)
{-# INLINE sendMessage' #-}

-- | Send multiple messages to different connections (SEND command) in Reader monad
sendMessages' :: AgentClient -> [MsgReq] -> AM [Either AgentErrorType (AgentMsgId, PQEncryption)]
sendMessages' c = sendMessagesB' c . map Right
{-# INLINE sendMessages' #-}

sendMessagesB' :: forall t. Traversable t => AgentClient -> t (Either AgentErrorType MsgReq) -> AM (t (Either AgentErrorType (AgentMsgId, PQEncryption)))
sendMessagesB' c reqs = do
  (_, connIds) <- liftEither $ foldl' addConnId (Right ("", S.empty)) reqs
  lift $ sendMessagesB_ c reqs connIds
  where
    addConnId acc@(Right (prevId, s)) (Right (connId, _, _, _))
      | B.null connId = if B.null prevId then Left $ INTERNAL "sendMessages: empty first connId" else acc
      | connId `S.member` s = Left $ INTERNAL "sendMessages: duplicate connId"
      | otherwise = Right (connId, S.insert connId s)
    addConnId acc _ = acc

sendMessagesB_ :: forall t. Traversable t => AgentClient -> t (Either AgentErrorType MsgReq) -> Set ConnId -> AM' (t (Either AgentErrorType (AgentMsgId, PQEncryption)))
sendMessagesB_ c reqs connIds = withConnLocks c connIds "sendMessages" $ do
  prev <- newTVarIO Nothing
  reqs' <- withStoreBatch c $ \db -> fmap (mapM $ getConn_ db prev) reqs
  let (toEnable, reqs'') = mapAccumL prepareConn [] reqs'
  void $ withStoreBatch' c $ \db -> map (\connId -> setConnPQSupport db connId PQSupportOn) $ S.toList toEnable
  -- the device used the connections that it asked for: they can be given to another device after this delivery
  atomically $ modifyTVar' (leaseWanted c) $ \m -> if M.null m then m else foldr (\(connId, _, _, _) -> M.delete connId) m [r | Right r <- toList reqs]
  enqueueMessagesB c reqs''
  where
    getConn_ :: DB.Connection -> TVar (Maybe (Either AgentErrorType SomeConn)) -> MsgReq -> IO (MsgReq, Either AgentErrorType SomeConn)
    getConn_ db prev req@(connId, _, _, _) =
      (req,)
        <$> if B.null connId
          then fromMaybe (Left $ INTERNAL "sendMessagesB_: empty prev connId") <$> readTVarIO prev
          else do
            conn <- ifM (connHeld db connId) (first storeError <$> getConn db connId) (pure $ Left $ CONN NOT_HELD "sendMessagesB")
            conn <$ atomically (writeTVar prev $ Just conn)
    prepareConn :: Set ConnId -> Either AgentErrorType (MsgReq, Either AgentErrorType SomeConn) -> (Set ConnId, Either AgentErrorType (Either AgentErrorType (ConnData, NonEmpty SndQueue), Maybe PQEncryption, MsgFlags, ValueOrRef AMessage))
    prepareConn s (Left e) = (s, Left e)
    prepareConn s (Right ((_, pqEnc, msgFlags, msgOrRef), conn_)) = case conn_ of
      Right (SomeConn cType conn) -> case conn of
        DuplexConnection cData _ sqs -> prepareMsg cData sqs
        SndConnection cData sq -> prepareMsg cData [sq]
        -- we can't fail here, as it may prevent delivery of subsequent messages that reference the body of the failed message.
        _ -> (s, mkReq $ Left $ CONN SIMPLEX $ "sendMessagesB_ " <> show (connType cType))
      Left e -> (s, mkReq $ Left e)
      where
        prepareMsg :: ConnData -> NonEmpty SndQueue -> (Set ConnId, Either AgentErrorType (Either AgentErrorType (ConnData, NonEmpty SndQueue), Maybe PQEncryption, MsgFlags, ValueOrRef AMessage))
        prepareMsg cData@ConnData {connId, pqSupport} sqs
          | ratchetSyncSendProhibited cData = (s, mkReq $ Left $ CMD PROHIBITED "sendMessagesB: send prohibited")
          -- connection is only updated if PQ encryption was disabled, and now it has to be enabled.
          -- support for PQ encryption (small message envelopes) will not be disabled when message is sent.
          | pqEnc == PQEncOn && pqSupport == PQSupportOff =
              let cData' = cData {pqSupport = PQSupportOn} :: ConnData
               in (S.insert connId s, mkReq $ Right (cData', sqs))
          | otherwise = (s, mkReq $ Right (cData, sqs))
        mkReq csqs_ = Right (csqs_, Just pqEnc, msgFlags, A_MSG <$> msgOrRef)

-- / async command processing v v v

enqueueCommand :: AgentClient -> ACorrId -> ConnId -> Maybe SMPServer -> AgentCommand -> AM ()
enqueueCommand c corrId connId server aCommand = do
  withStore c $ \db -> createCommand db corrId connId server aCommand
  lift . void $ getAsyncCmdWorker True c connId server

resumeSrvCmds :: AgentClient -> ConnId -> Maybe SMPServer -> AM' ()
resumeSrvCmds = void .:. getAsyncCmdWorker False
{-# INLINE resumeSrvCmds #-}

resumeConnCmds :: AgentClient -> [ConnId] -> AM ()
resumeConnCmds c connIds = do
  connSrvs <- withStore' c (`getPendingCommandServers` connIds)
  lift $ mapM_ (\(connId, srvs) -> mapM_ (resumeSrvCmds c connId) srvs) connSrvs

resumeAllCommands :: AgentClient -> AM ()
resumeAllCommands c = do
  connSrvs <- withStore' c getAllPendingCommandConns `catchAllErrors` (\e -> liftIO (print e) >> throwE e)
  lift $ mapM_ (uncurry $ resumeSrvCmds c) connSrvs

getAsyncCmdWorker :: Bool -> AgentClient -> ConnId -> Maybe SMPServer -> AM' Worker
getAsyncCmdWorker hasWork c connId server =
  getAgentWorker "async_cmd" hasWork c (connId, server) (asyncCmdWorkers c) (runCommandProcessing c connId server)

data CommandCompletion = CCMoved | CCCompleted | CCDeleted

runCommandProcessing :: AgentClient -> ConnId -> Maybe SMPServer -> Worker -> AM ()
runCommandProcessing c@AgentClient {subQ} connId server_ Worker {doWork} = do
  AgentConfig {messageRetryInterval = RetryInterval2 {riFast}, commandQuotaRetryInterval} <- asks config
  let ri = RetryInterval2 {riSlow = commandQuotaRetryInterval, riFast}
  forever $ do
    atomically $ endAgentOperation c AOSndNetwork
    lift $ waitForWork doWork
    liftIO $ throwWhenInactive c
    atomically $ beginAgentOperation c AOSndNetwork
    withWork c doWork (\db -> getPendingServerCommand db connId server_) $ runProcessCmd ri
  where
    runProcessCmd ri cmd = do
      pending <- newTVarIO []
      processCmd ri cmd pending
      mapM_ (atomically . writeTBQueue subQ) . reverse =<< readTVarIO pending
    processCmd :: RetryInterval2 -> PendingCommand -> TVar [ATransmission] -> AM ()
    processCmd ri PendingCommand {cmdId, corrId, userId, command, createdAt} pendingCmds = case command of
      AClientCommand cmd -> case cmd of
        NEW enableNtfs (ACM cMode) pqEnc subMode useDR -> noServer $ do
          triedHosts <- newTVarIO S.empty
          tryCommand . withNextSrv c userId storageSrvs triedHosts [] $ \srv -> do
            CCLink cReq _ <- newRcvConnSrv c NRMBackground userId connId enableNtfs cMode Nothing Nothing pqEnc useDR subMode srv
            notify $ INV (ACR cMode cReq)
        LSET userLinkData clientData ->
          withServer' . tryCommand $ do
            link <- setConnShortLink' c NRMBackground connId SCMContact userLinkData clientData False Nothing
            notify $ LINK link userLinkData
        LGET shortLink ->
          withServer' . tryCommand $ do
            (fixedData, linkData, connReq) <- getConnShortLink' c NRMBackground userId shortLink
            notify $ LDATA fixedData linkData connReq
        JOIN (JRInvitationDR dr@DRInvitation {replyQueue}) subMode ownCInfo -> noServer $ do
          triedHosts <- newTVarIO S.empty
          tryAtomicCommand . withNextSrv c userId storageSrvs triedHosts [qServer replyQueue] $ \srv -> do
            let startJoin cData sq_ = (,(Nothing, Nothing)) <$> maybe (startJoinInvitationDR c userId cData dr) pure sq_
            sqSecured <- joinConnSrvAsync c cmdId connId startJoin ownCInfo subMode srv
            notify $ JOINED sqSecured
        JOIN (JRConnReq enableNtfs (ACR _ cReq@(CRInvitationUri ConnReqUriData {crSmpQueues = q :| _} _)) pqEnc) subMode connInfo -> noServer $ do
          triedHosts <- newTVarIO S.empty
          tryAtomicCommand . withNextSrv c userId storageSrvs triedHosts [qServer q] $ \srv -> do
            let startJoin _ sq_ = first snd <$> startJoinInvitation c userId connId sq_ enableNtfs cReq pqEnc
            sqSecured <- joinConnSrvAsync c cmdId connId startJoin connInfo subMode srv
            notify $ JOINED sqSecured
        -- TODO TBC using joinConnSrvAsync for contact URIs, with receive queue created asynchronously.
        -- Currently joinConnSrv is used because even joinConnSrvAsync for invitation URIs creates receive queue synchronously.
        JOIN (JRConnReq enableNtfs (ACR _ cReq@(CRContactUri ConnReqUriData {crSmpQueues = q :| _} _)) pqEnc) subMode connInfo -> noServer $ do
          triedHosts <- newTVarIO S.empty
          tryCommand . withNextSrv c userId storageSrvs triedHosts [qServer q] $ \srv -> do
            sqSecured <- joinConnSrv c NRMBackground userId connId enableNtfs cReq connInfo pqEnc subMode srv
            notify $ JOINED sqSecured
        JOIN (JRServiceReq cReq@(CRContactUri ConnReqUriData {crSmpQueues = q :| _} _) pqEnc signKey_) subMode connInfo -> noServer $ do
          triedHosts <- newTVarIO S.empty
          tryCommand . withNextSrv c userId storageSrvs triedHosts [qServer q] $ \srv ->
            withConnLock c connId "JOIN service request" $
              atomically (TM.lookup connId (serviceRequests c)) >>= \case
                Nothing -> pure ()
                Just v -> do
                  let mkInner replyQInfo binding = AgentServiceRequest (replyQInfo :| []) (signServiceReq (C.unStored <$> signKey_) binding connInfo) connInfo
                  void (joinConnSrv' c NRMBackground userId connId False cReq connInfo pqEnc subMode srv mkInner)
                    `catchAllErrors` \e ->
                      if temporaryOrHostError e
                        then throwE e
                        else atomically $ void $ tryPutTMVar v $ Left e -- will not overwrite existing result
        LET confId ownCInfo -> withServer' . tryAtomicCommand $ allowConnection' c (Just cmdId) connId confId ownCInfo >> notify OK
        ACK msgId rcptInfo_ -> withServer' . tryAtomicCommand $ ackMessage' c (Just cmdId) connId msgId rcptInfo_ >> notify OK
        SWCH ->
          noServer . tryAtomicWithLock "switchConnection" $
            withStore c (`getConn` connId) >>= \case
              SomeConn _ conn@(DuplexConnection _ (replaced :| _rqs) _) ->
                switchDuplexConnection c NRMBackground (Just cmdId) conn replaced >>= notify . SWITCH QDRcv SPStarted
              _ -> throwE $ CMD PROHIBITED "SWCH: not duplex"
        DEL -> withServer' . tryAtomicCommand $ deleteConnection' c NRMBackground connId >> notify OK
      AInternalCommand cmd -> case cmd of
        ICAckDel rId srvMsgId msgId -> withServer $ \srv ->
          tryAtomicCommand $ withConnLockNotify c connId "ICAckDel" $ do
            t_ <- ack srv rId srvMsgId
            withStore' c (\db -> deleteMsg db connId msgId >> deleteCommand db cmdId)
            pure t_
        ICAck rId srvMsgId -> withServer $ \srv ->
          tryCommand $ withConnLockNotify c connId "ICAck" $ ack srv rId srvMsgId
        ICAllowSecure _rId senderKey -> withServer' . tryMoveableWithLock "ICAllowSecure" $ do
          (SomeConn _ conn, AcceptedConfirmation {senderConf, ownConnInfo}) <-
            withStore c $ \db -> runExceptT $ (,) <$> ExceptT (getConn db connId) <*> ExceptT (getAcceptedConfirmation db connId)
          let connectReplyQueues_ cData sq_ = case L.nonEmpty $ smpReplyQueues senderConf of
                Just qs -> connectReplyQueues c cmdId cData ownConnInfo sq_ qs $> CCDeleted
                Nothing -> pure CCCompleted
          case conn of
            RcvConnection cData rq -> do
              mapM_ (secure rq) senderKey
              connectReplyQueues_ cData Nothing
            -- duplex connection is matched to handle SKEY retries
            DuplexConnection cData _ (sq :| _) -> do
              tryAllErrors (connectReplyQueues_ cData (Just sq)) >>= \case
                Right cc -> pure cc
                Left e
                  | temporaryOrHostError e && Just server /= server_ -> do
                      -- In case the server is different we update server to remove command from this (connId, srv) queue
                      withStore c $ \db -> updateCommandServer db cmdId server
                      lift . void $ getAsyncCmdWorker True c connId (Just server)
                      pure CCMoved
                  | otherwise -> throwE e
              where
                server = qServer sq
            _ -> throwE $ INTERNAL $ "incorrect connection type " <> show (internalCmdTag cmd)
        ICDuplexSecure _rId senderKey -> withServer' . tryAtomicWithLock "ICDuplexSecure" . withDuplexConn $ \(DuplexConnection cData (rq :| _) (sq :| _)) -> do
          secure rq senderKey
          void $ enqueueMessage c (Just cmdId) cData sq SMP.MsgFlags {notification = True} HELLO
        ICReplyDel -> withServer' . tryWithLock "ICReplyDel" $
          withStore c (`getConn` connId) >>= \case
            SomeConn _ (SndConnection cData sq) -> sendReplySync c NRMBackground (cData, sq)
            _ -> throwE $ INTERNAL "ICReplyDel: incorrect connection type"
        -- ICDeleteConn is no longer used, but it can be present in old client databases
        ICDeleteConn -> withStore' c (`deleteCommand` cmdId)
        ICDeleteRcvQueue rId -> withServer $ \srv -> tryAtomicWithLock "ICDeleteRcvQueue" $ do
          rq <- withStore c (\db -> getDeletedRcvQueue db connId srv rId)
          maxErrs <- asks $ deleteErrorCount . config
          tryAllErrors (deleteQueue c NRMBackground rq) >>= \case
            Left e | temporaryOrHostError e && deleteErrors rq + 1 < maxErrs -> do
              withStore' c (`incRcvDeleteErrors` rq)
              throwE e
            _ -> withStore' c $ \db -> deleteConnRcvQueue db rq >> deleteCommand db cmdId
        ICQSecure rId senderKey ->
          withServer $ \srv -> tryAtomicWithLock "ICQSecure" . withDuplexConn $ \(DuplexConnection cData rqs sqs) ->
            case find (sameQueue (srv, rId)) rqs of
              Just rq'@RcvQueue {server, sndId, status, dbReplaceQueueId = Just replaceQId} ->
                case find ((replaceQId ==) . dbQId) rqs of
                  Just rq1 -> if status /= Confirmed then withStore' c (`deleteCommand` cmdId) else do
                    secureQueue c NRMBackground rq' senderKey
                    -- we may add more statistics special to queue rotation later on,
                    -- not accounting secure during rotation for now:
                    -- incSMPServerStat c userId server connSecured
                    rq1' <- withStore' c $ \db -> setRcvQueueStatus db rq' Secured >> setRcvSwitchStatus db rq1 (Just RSSendingQUSE)
                    void . enqueueMessages c cData sqs SMP.noMsgFlags $ QUSE [((server, sndId), True)]
                    withStore' c (`deleteCommand` cmdId)
                    let rqs' = updatedQs rq1' rqs
                        conn' = DuplexConnection cData rqs' sqs
                    cStats <- connectionStats c conn'
                    notify $ SWITCH QDRcv SPSecured cStats
                  _ -> internalErr "ICQSecure: no switching queue found"
              _ -> internalErr "ICQSecure: queue address not found in connection"
        ICQSndSecure sId ->
          withServer $ \srv -> tryWithLock "ICQSndSecure" . withDuplexConn $ \(DuplexConnection cData@ConnData {connAgentVersion} rqs sqs) ->
            case findQ (srv, sId) sqs of
              Nothing -> internalErr "ICQSndSecure: queue address not found in connection"
              Just sq'@SndQueue {dbReplaceQueueId} ->
                case dbReplaceQueueId >>= \replaceQId -> find ((replaceQId ==) . dbQId) sqs of
                  Just oldSq -> do
                    secureSndQueue c NRMBackground sq'
                    let confMsg = smpEncode $ AgentConfirmation {agentVersion = connAgentVersion, e2eEncryption_ = Nothing, encConnInfo = ""}
                    void $ sendConfirmation c NRMBackground sq' confMsg
                    oldSq' <- withStore' c $ \db -> do
                      setSndQueueStatus db sq' Active
                      setSndQueuePrimary db connId sq'
                      setSndSwitchStatus db oldSq $ Just SSSendingQEND
                    let sq'' = (sq' :: SndQueue) {status = Active, primary = True, dbReplaceQueueId = Nothing}
                    pending <- withStore' c $ \db -> countSndQueueDeliveries db sq''
                    atomically $ modifyTVar' (msgDeliveryOp c) $ \s -> s {opsInProgress = opsInProgress s + pending}
                    lift $ resumeMsgDelivery c sq''
                    void $ enqueueMessages c cData [oldSq, sq''] SMP.noMsgFlags $ QEND [qAddress oldSq]
                    let conn' = DuplexConnection cData rqs (updatedQs oldSq' $ updatedQs sq'' sqs)
                    cStats <- connectionStats c conn'
                    notify $ SWITCH QDSnd SPSecured cStats
                  Nothing ->
                    forM_ (find (\q -> sndSwchStatus q == Just SSSendingQEND) sqs) $ \oldSq ->
                      void $ enqueueMessages c cData [oldSq, sq'] SMP.noMsgFlags $ QEND [qAddress oldSq]
        ICQDelete rId -> do
          withServer $ \srv -> tryAtomicWithLock "ICQDelete" . withDuplexConn $ \(DuplexConnection cData@ConnData {enableNtfs} rqs sqs) -> do
            case removeQ (srv, rId) rqs of
              Nothing -> internalErr "ICQDelete: queue address not found in connection"
              Just (rq'@RcvQueue {primary}, rq'' : rqs')
                | primary -> internalErr "ICQDelete: cannot delete primary rcv queue"
                | otherwise -> do
                    checkRQSwchStatus rq' RSReceivedMessage
                    tryAllErrors (deleteQueue c NRMBackground rq') >>= \case
                      Right () -> finalizeSwitch
                      Left e
                        | temporaryOrHostError e -> throwE e
                        | otherwise -> finalizeSwitch >> notify (ERR e)
                where
                  finalizeSwitch = do
                    withStore' c $ \db -> deleteConnRcvQueue db rq' >> deleteCommand db cmdId
                    when enableNtfs $ do
                      ns <- asks ntfSupervisor
                      liftIO $ sendNtfSubCommand ns (NSCCreate, [connId])
                    let conn' = DuplexConnection cData (rq'' :| rqs') sqs
                    cStats <- connectionStats c conn'
                    notify $ SWITCH QDRcv SPCompleted cStats
              _ -> internalErr "ICQDelete: cannot delete the only queue in connection"
        where
          ack srv rId srvMsgId =
            withStore' c (\db -> getRcvQueue db connId srv rId) >>= \case
              Right rq -> ackQueueMessage c rq srvMsgId
              Left SEConnNotFound -> pure Nothing
              Left e -> throwE $ storeError e
          secure :: RcvQueue -> SMP.SndPublicAuthKey -> AM ()
          secure rq@RcvQueue {server} senderKey = do
            secureQueue c NRMBackground rq senderKey
            incSMPServerStat c userId server connSecured
            withStore' c $ \db -> setRcvQueueStatus db rq Secured
      where
        withServer a = case server_ of
          Just srv -> a srv
          _ -> internalErr "command requires server"
        withServer' = withServer . const
        noServer a = case server_ of
          Nothing -> a
          _ -> internalErr "command requires no server"
        withDuplexConn :: (Connection 'CDuplex -> AM ()) -> AM ()
        withDuplexConn a =
          withStore c (`getConn` connId) >>= \case
            SomeConn _ conn@DuplexConnection {} -> a conn
            _ -> internalErr "command requires duplex connection"
        tryCommand action = tryMoveableCommand (action $> CCCompleted)
        tryAtomicCommand action = tryMoveableCommand (action $> CCDeleted)
        tryMoveableCommand action = withRetryInterval2 ri $ \_ loop -> do
          liftIO $ waitWhileSuspended c
          liftIO $ waitForUserNetwork c
          tryAllErrors action >>= \case
            Left e@(SMP _ SMP.QUOTA) -> do
              AgentConfig {quotaExceededTimeout} <- asks config
              expireTs <- addUTCTime (-quotaExceededTimeout) <$> liftIO getCurrentTime
              if createdAt < expireTs
                then cmdError e
                else retrySndOp c $ loop RISlow
            Left e
              | temporaryOrHostError e -> retrySndOp c $ loop RIFast
              | otherwise -> cmdError e
            Right CCCompleted -> withStore' c (`deleteCommand` cmdId)
            Right CCMoved -> pure () -- command processing moved to another command queue
            Right CCDeleted -> pure ()
        tryWithLock name = tryCommand . withConnLock c connId name
        tryAtomicWithLock name = tryAtomicCommand . withConnLock c connId name
        tryMoveableWithLock name = tryMoveableCommand . withConnLock c connId name
        internalErr s = cmdError $ INTERNAL $ s <> ": " <> show (agentCommandTag command)
        cmdError e = notify (ERR e) >> withStore' c (`deleteCommand` cmdId)
        notify :: forall e. AEntityI e => AEvent e -> AM ()
        notify cmd =
          let t = (corrId, connId, AEvt (sAEntity @e) cmd)
           in atomically $ ifM (isFullTBQueue subQ) (modifyTVar' pendingCmds (t :)) (writeTBQueue subQ t)
-- ^ ^ ^ async command processing /

enqueueMessages :: AgentClient -> ConnData -> NonEmpty SndQueue -> MsgFlags -> AMessage -> AM (AgentMsgId, PQEncryption)
enqueueMessages c cData sqs msgFlags aMessage = do
  when (ratchetSyncSendProhibited cData) $ throwE $ INTERNAL "enqueueMessages: ratchet is not synchronized"
  enqueueMessages' c cData sqs msgFlags aMessage

enqueueMessages' :: AgentClient -> ConnData -> NonEmpty SndQueue -> MsgFlags -> AMessage -> AM (AgentMsgId, CR.PQEncryption)
enqueueMessages' c cData sqs msgFlags aMessage =
  ExceptT $ runIdentity <$> enqueueMessagesB c (Identity (Right (Right (cData, sqs), Nothing, msgFlags, vrValue aMessage)))
{-# INLINE enqueueMessages' #-}

enqueueMessagesB :: Traversable t => AgentClient -> t (Either AgentErrorType (Either AgentErrorType (ConnData, NonEmpty SndQueue), Maybe PQEncryption, MsgFlags, ValueOrRef AMessage)) -> AM' (t (Either AgentErrorType (AgentMsgId, PQEncryption)))
enqueueMessagesB c reqs = do
  reqs' <- enqueueMessageB c Nothing reqs
  enqueueSavedMessageB c $ mapMaybe snd $ rights $ toList reqs'
  pure $ fst <$$> reqs'

isActiveSndQ :: ConnData -> SndQueue -> Bool
isActiveSndQ ConnData {connAgentVersion} sq@SndQueue {status, sndSwchStatus} =
  sndSwchStatus /= Just SSSendingQEND
    && (status == Secured || status == Active || (connAgentVersion >= rpcAddressSMPAgentVersion && securingSndQueue sq))
{-# INLINE isActiveSndQ #-}

enqueueMessage :: AgentClient -> Maybe AsyncCmdId -> ConnData -> SndQueue -> MsgFlags -> AMessage -> AM (AgentMsgId, PQEncryption)
enqueueMessage c cmdId_ cData sq msgFlags aMessage =
  ExceptT $ fmap fst . runIdentity <$> enqueueMessageB c cmdId_ (Identity (Right (Right (cData, [sq]), Nothing, msgFlags, vrValue aMessage)))
{-# INLINE enqueueMessage #-}

-- this function is used only for sending messages in batch, it returns the list of successes to enqueue additional deliveries
enqueueMessageB :: forall t. Traversable t => AgentClient -> Maybe AsyncCmdId -> t (Either AgentErrorType (Either AgentErrorType (ConnData, NonEmpty SndQueue), Maybe PQEncryption, MsgFlags, ValueOrRef AMessage)) -> AM' (t (Either AgentErrorType ((AgentMsgId, PQEncryption), Maybe ([SndQueue], AgentMsgId))))
enqueueMessageB c cmdId_ reqs = do
  cfg <- asks config
  (_, reqMids) <- unsafeWithStore c $ \db -> do
    res@(_, rs) <- mapAccumLM (\ids r -> storeSentMsg db cfg ids r `E.catchAny` \e -> (ids,) <$> handleInternal e) IM.empty reqs
    when (all isRight rs) $ mapM_ (deleteCommand db) cmdId_
    pure res
  forME reqMids $ submitSentMsg c
  where
    handleInternal :: E.SomeException -> IO (Either AgentErrorType b)
    handleInternal = pure . Left . INTERNAL . show

submitSentMsg :: AgentClient -> ((Either AgentErrorType (ConnData, NonEmpty SndQueue), Maybe PQEncryption, MsgFlags, ValueOrRef AMessage), InternalId, PQEncryption) -> AM' (Either AgentErrorType ((AgentMsgId, PQEncryption), Maybe ([SndQueue], AgentMsgId)))
submitSentMsg c ((csqs_, _, _, _), InternalId msgId, pqSecr) = forM csqs_ $ \(cData, sq :| sqs) -> do
  submitPendingMsg c sq
  let sqs' = filter (isActiveSndQ cData) sqs
  pure ((msgId, pqSecr), if null sqs' then Nothing else Just (sqs', msgId))

storeSentMsg ::
  DB.Connection ->
  AgentConfig ->
  IntMap (Maybe Int64, AMessage) ->
  Either AgentErrorType (Either AgentErrorType (ConnData, NonEmpty SndQueue), Maybe PQEncryption, MsgFlags, ValueOrRef AMessage) ->
  IO (IntMap (Maybe Int64, AMessage), Either AgentErrorType ((Either AgentErrorType (ConnData, NonEmpty SndQueue), Maybe PQEncryption, MsgFlags, ValueOrRef AMessage), InternalId, PQEncryption))
storeSentMsg db cfg aMessageIds = \case
  Left e -> pure (aMessageIds, Left e)
  Right req@(csqs_, pqEnc_, msgFlags, mbr) -> case mbr of
    VRValue i_ aMessage -> case i_ >>= (`IM.lookup` aMessageIds) of
      Just _ -> pure (aMessageIds, Left $ INTERNAL "enqueueMessageB: storeSentMsg duplicate saved message body")
      Nothing -> do
        (mbId_, r) <- case csqs_ of
          Left e -> pure (Nothing, Left e)
          Right (cData, sq :| _) -> do
            mbId <- createSndMsgBody db aMessage
            (Just mbId,) <$> storeSentMsg_ cData sq mbId aMessage
        let aMessageIds' = maybe id (`IM.insert` (mbId_, aMessage)) i_ aMessageIds
        pure (aMessageIds', r)
    VRRef i -> case csqs_ of
      Left e -> pure $ (aMessageIds, Left e)
      Right (cData, sq :| _) -> case IM.lookup i aMessageIds of
        Just (Just mbId, aMessage) -> (aMessageIds,) <$> storeSentMsg_ cData sq mbId aMessage
        Just (Nothing, aMessage) -> do
          mbId <- createSndMsgBody db aMessage
          let aMessageIds' = IM.insert i (Just mbId, aMessage) aMessageIds
          (aMessageIds',) <$> storeSentMsg_ cData sq mbId aMessage
        Nothing -> pure (aMessageIds, Left $ INTERNAL "enqueueMessageB: storeSentMsg missing saved message body id")
    where
      storeSentMsg_ cData@ConnData {connId} sq sndMsgBodyId aMessage = fmap (first storeError) $ runExceptT $ do
        let AgentConfig {e2eEncryptVRange} = cfg
        internalTs <- liftIO getCurrentTime
        (internalId, internalSndId, prevMsgHash) <- ExceptT $ updateSndIds db connId
        -- We need to do pre-flight encoding that is not stored in database
        -- to calculate its hash and remember it on connection (createSndMsg -> updateSndMsgHash)
        -- to enable next enqueue.
        -- (As encoding is different per connection, we can't store shared body, so it's repeated on delivery)
        let agentMsgStr = encodeAgentMsgStr aMessage internalSndId prevMsgHash
            internalHash = C.sha256Hash agentMsgStr
            currentE2EVersion = maxVersion e2eEncryptVRange
        (mek, paddedLen, pqEnc) <- agentRatchetEncryptHeader db cData e2eEncAgentMsgLength pqEnc_ currentE2EVersion
        withExceptT (SEAgentError . cryptoError) $ CR.rcCheckCanPad paddedLen agentMsgStr
        let msgType = aMessageType aMessage
            -- msgBody is empty, because snd_messages record is linked to snd_message_bodies
            msgData = SndMsgData {internalId, internalSndId, internalTs, msgType, msgFlags, msgBody = "", pqEncryption = pqEnc, internalHash, prevMsgHash, sndMsgPrepData_ = Just SndMsgPrepData {encryptKey = mek, paddedLen, sndMsgBodyId}}
        liftIO $ createSndMsg db connId msgData
#if !defined(dbPostgres)
        -- for a client that watches the connection (watchSentMsgs)
        liftIO $ when (msgType == AM_A_MSG_) $ setSndTaken db connId (unId internalId)
#endif
        liftIO $ createSndMsgDelivery db sq internalId
        pure (req, internalId, pqEnc)

encodeAgentMsgStr :: AMessage -> InternalSndId -> PrevSndMsgHash -> ByteString
encodeAgentMsgStr aMessage internalSndId prevMsgHash = do
  let privHeader = APrivHeader (unSndId internalSndId) prevMsgHash
      agentMsg = AgentMessage privHeader aMessage
   in smpEncode agentMsg

enqueueSavedMessage :: AgentClient -> AgentMsgId -> SndQueue -> AM' ()
enqueueSavedMessage c msgId sq = enqueueSavedMessageB c $ Identity ([sq], msgId)
{-# INLINE enqueueSavedMessage #-}

enqueueSavedMessageB :: Foldable t => AgentClient -> t ([SndQueue], AgentMsgId) -> AM' ()
enqueueSavedMessageB c reqs = do
  -- saving to the database is in the start to avoid race conditions when delivery is read from queue before it is saved
  void $ withStoreBatch' c $ \db -> concatMap (storeDeliveries db) reqs
  -- TODO this needs to be optimized to insert them in one query
  forM_ reqs $ \(sqs, _) -> forM sqs $ submitPendingMsg c
  where
    storeDeliveries :: DB.Connection -> ([SndQueue], AgentMsgId) -> [IO ()]
    storeDeliveries db (sqs, msgId) = do
      let mId = InternalId msgId
       in map (\sq -> createSndMsgDelivery db sq mId) sqs

resumeMsgDelivery :: AgentClient -> SndQueue -> AM' ()
-- hasWork is passed as False to avoid unnecessary write to TMVar:
-- - new worker is always created by "some work to do".
-- - if the worker already exists, there is no need to "push" it again.
resumeMsgDelivery c sq = unless (securingSndQueue sq) $ void $ getDeliveryWorker False c sq
{-# INLINE resumeMsgDelivery #-}

securingSndQueue :: SndQueue -> Bool
securingSndQueue SndQueue {status, dbReplaceQueueId} = status == New && isJust dbReplaceQueueId
{-# INLINE securingSndQueue #-}

getDeliveryWorker :: Bool -> AgentClient -> SndQueue -> AM' (Worker, TMVar ())
getDeliveryWorker hasWork c sq =
  getAgentWorker' fst mkLock "msg_delivery" hasWork c (qAddress sq) (smpDeliveryWorkers c) (runSmpQueueMsgDelivery c sq)
  where
    mkLock w = do
      retryLock <- newEmptyTMVar
      pure (w, retryLock)

submitPendingMsg :: AgentClient -> SndQueue -> AM' ()
submitPendingMsg c sq = unless (securingSndQueue sq) $ do
  atomically $ modifyTVar' (msgDeliveryOp c) $ \s -> s {opsInProgress = opsInProgress s + 1}
  void $ getDeliveryWorker True c sq

-- | For tests only (E9vf3b, leaseTestAnswerDelay, off by default): the delivery waits after the router answered the next
-- SEND of this connection, before it reads the clock, as an answer that came late.
leaseTestAnswerWait :: AgentClient -> ConnId -> AM ()
leaseTestAnswerWait c connId = do
  delay <- atomically $ readTVar (leaseTestAnswerDelay c) >>= \case
    Just (cId, d) | cId == connId -> d <$ writeTVar (leaseTestAnswerDelay c) Nothing
    _ -> pure 0
  when (delay > 0) $ threadDelay delay

runSmpQueueMsgDelivery :: AgentClient -> SndQueue -> (Worker, TMVar ()) -> AM ()
runSmpQueueMsgDelivery c@AgentClient {subQ} sq@SndQueue {userId, connId, server, queueMode} (Worker {doWork}, qLock) = do
  AgentConfig {messageRetryInterval = ri, messageTimeout, serviceResponseTimeout, helloTimeout, quotaExceededTimeout} <- asks config
  forever $ do
    atomically $ endAgentOperation c AOSndNetwork
    lift $ waitForWork doWork
    liftIO $ throwWhenInactive c
    liftIO $ throwWhenNoDelivery c sq
    atomically $ beginAgentOperation c AOSndNetwork
    withWork c doWork (\db -> getPendingQueueMsg db connId sq) $
      \(rq_, PendingMsgData {msgId, msgType, msgBody, pqEncryption, msgFlags, msgRetryState, internalTs, internalSndId, prevMsgHash, pendingMsgPrepData_}) -> do
        atomically $ endAgentOperation c AOMsgDelivery -- this operation begins in submitPendingMsg
        let mId = unId msgId
            ri' = maybe id updateRetryInterval2 msgRetryState ri
            -- A notice of the lease protocol to another device of the user: of a forced takeover (LMForced), or of
            -- the removal of that device (LMRemoved). The sender counts on it when the router accepted it and it
            -- aged; the device that it is for cannot act while it waits unread at its router (R-FENCE). A notice
            -- that is not at the router fences nobody, so the time that it waited on this device does not make it
            -- accepted (E8, F5, condition 4: not delivered is not aged; E9f3): it does not expire, and it is tried
            -- until the router accepts it, or refuses it with AUTH while this device has a sign that the device is
            -- gone (authNoticeWaits). Read from the message, so that it holds also for a notice that the client sends
            -- itself (the chat sends LMRemoved with sendMessage to have its id), and after a restart.
            leaseNotice :: AM Bool
            leaseNotice = case pendingMsgPrepData_ of
              Just PendingMsgPrepData {sndMsgBody = A_MSG noticeBody} | isLeaseNotice noticeBody -> withStore' c (`connIsDevice` connId)
              _ -> pure False
            isLeaseNotice noticeBody = case smpDecode noticeBody of
              Right (DMLease LMForced {}) -> True
              Right (DMLease LMRemoved) -> True
              _ -> False
            -- The grant (the connection and its epoch) when this message carries the last part of a grant to another
            -- device of the user (E9vf7, see leaseGrantsUnclear).
            lastGrantPart :: Maybe (ConnId, Epoch)
            lastGrantPart = case pendingMsgPrepData_ of
              Just PendingMsgPrepData {sndMsgBody = A_MSG grantBody}
                | Right (DMLease (LMGrant leased grantEpoch _ pn np _)) <- smpDecode grantBody, pn + 1 == np -> Just (leased, grantEpoch)
              _ -> Nothing
            -- E9vf4 (E9v, finding 4; E8, F29 (a)): AUTH says that the queue of the device is not at its router. That is
            -- what a device that left leaves, but also what a router that lost its store answers while the device
            -- lives; if that router comes back from a backup before the device's session drops, the device never sees
            -- AUTH and its fence opens with the notice lost (two writers). No safety step needs AUTH counted as read,
            -- so a notice refused with AUTH counts as read only when this device has a sign that the device is gone:
            -- the user forgot or removed it (the user's confirmation that it is off or wiped, as LeaseX's QuarExit),
            -- or the connection is deleted (it said that it left). Otherwise the notice is tried again, as after other
            -- refusals (MWARN), and the client is told once that the device cannot be reached (DEV_UNREACHABLE).
            -- forgetDeviceConnection makes the delivery try again at once, so that a forget ends the wait.
            authNoticeWaits :: AM Bool
            authNoticeWaits = ifM leaseNotice (not <$> withStore' c (`deviceConnGone` connId)) (pure False)
            -- the message waited on this device for longer than the time of its kind of failure
            msgExpired :: UTCTime -> AM Bool
            msgExpired expireTs = if internalTs < expireTs then not <$> leaseNotice else pure False
        unreachableSent <- newTVarIO False
        withRetryLock2 ri' qLock $ \riState loop -> do
          liftIO $ waitWhileSuspended c
          liftIO $ waitForUserNetwork c
          -- this try carries a send deadline: the SEND is on a leased connection (E9vf3); and its fence check (E9vf3b)
          leasedTry <- newTVarIO False
          leasedAt <- newTVarIO Nothing
          resp <- tryAllErrors $ do
            -- A message of a connection that this device does not hold any more is not sent: another device took it
            -- by force (its notice came after the message was encrypted here), or this device left. It was encrypted
            -- with the keys that the peer replaced: the peer would drop it (E8: a stopped holder's outbox is empty).
            unlessM (withStore' c (`connHeld` connId)) $ throwE $ CONN NOT_HELD "delivery: the connection is held by another device"
            -- R-FENCE: checked before every attempt to send, also a repeated one
            fenceAt <- lift (leaseFenceOpenAt c fenceSend connId) >>= maybe (lift (logFenceClosed c connId "send") >> throwE (leaseFenceError server)) pure
            -- δ (E9vf3): on a leased connection the SMP client writes the SEND only within fenceSendDeadline of the
            -- check, and drops it after (a network error: it is checked and tried again below)
            deadline <- liftIO $ leaseSendDeadline c connId fenceAt
            atomically $ writeTVar leasedTry (isJust deadline) >> writeTVar leasedAt fenceAt
            case msgType of
              AM_CONN_INFO -> sendConfirmationBy c deadline NRMBackground sq msgBody
              AM_CONN_INFO_REPLY -> sendConfirmationBy c deadline NRMBackground sq msgBody
              AM_RJCT -> sendConfirmationBy c deadline NRMBackground sq msgBody
              AM_SRV_RESP -> sendConfirmationBy c deadline NRMBackground sq msgBody
              _ -> case pendingMsgPrepData_ of
                Nothing -> sendAgentMessageBy c deadline sq msgFlags msgBody
                Just PendingMsgPrepData {encryptKey, paddedLen, sndMsgBody} -> do
                  let agentMsgStr = encodeAgentMsgStr sndMsgBody internalSndId prevMsgHash
                  AgentConfig {smpAgentVRange} <- asks config
                  encAgentMessage <- liftError cryptoError $ CR.rcEncryptMsg encryptKey paddedLen agentMsgStr
                  let agentVersion = maxVersion smpAgentVRange
                      msgBody' = smpEncode $ AgentMsgEnvelope {agentVersion, encAgentMessage}
                  sendAgentMessageBy c deadline sq msgFlags msgBody'
          case resp of
            Left e -> do
              when (leaseSendLate e) $ do
                atomically $ modifyTVar' (leaseSendsLate c) (+ 1)
                logWarn "delivery: a SEND on a leased connection was not written within the send deadline, checking the fence again"
              -- R-REPORT (E8): a leased SEND that the router did not confirm, also one dropped as late or one whose
              -- session was aborted (R-SEND-ABORT), makes the connection dirty: the router may have it, or get it late
              -- The mark is stored before the try is recorded and tried again (E9vf3b; E8, task 322, (a)): a device that is
              -- stopped after this reads the notice of a forced takeover after it starts again, and reports then.
              whenM (readTVarIO leasedTry) $ when (leaseSendLate e || not (sendNotTaken e)) $ markSendDirty
              -- E9vf7: the router may have this last part of a grant although it did not answer that it took it; the
              -- device may get the grant, and it is not taken back when the device connection is deleted (reclaimGrants)
              forM_ lastGrantPart $ \grant -> unless (sendNotTaken e) $ atomically $ modifyTVar' (leaseGrantsUnclear c) $ S.insert grant
              let err = if msgType == AM_A_MSG_ then MERR mId e else ERR e
              case e of
                SMP _ SMP.QUOTA -> do
                  incSMPServerStat c userId server sentQuotaErrs
                  case msgType of
                    AM_CONN_INFO -> connError msgId NOT_AVAILABLE
                    AM_CONN_INFO_REPLY -> connError msgId NOT_AVAILABLE
                    _ -> do
                      expireTs <- addUTCTime (-quotaExceededTimeout) <$> liftIO getCurrentTime
                      expired <- msgExpired expireTs
                      if expired
                        then notifyDelMsgs msgId e expireTs
                        else do
                          notify $ MWARN (unId msgId) e
                          retrySndMsg RISlow
                SMP _ SMP.AUTH -> do
                  incSMPServerStat c userId server sentAuthErrs
                  case msgType of
                    AM_CONN_INFO -> connError msgId NOT_AVAILABLE
                    AM_CONN_INFO_REPLY -> connError msgId NOT_AVAILABLE
                    AM_RATCHET_INFO -> connError msgId NOT_AVAILABLE
                    -- in duplexHandshake mode (v2) HELLO is only sent once, without retrying,
                    -- because the queue must be secured by the time the confirmation or the first HELLO is received
                    AM_HELLO_ -> case rq_ of
                      -- party initiating connection
                      Just _ -> connError msgId NOT_AVAILABLE
                      -- party joining connection
                      _ -> connError msgId NOT_ACCEPTED
                    AM_A_MSG_ ->
                      ifM
                        authNoticeWaits
                        ( do
                            notify $ MWARN mId e
                            unlessM (atomically $ swapTVar unreachableSent True) $ notify $ DEV_UNREACHABLE mId
                            retrySndMsg RISlow
                        )
                        (notifyDel msgId err)
                    AM_A_RCVD_ -> delMsg msgId
                    AM_QCONT_ -> notifyDel msgId err
                    AM_QADD_ -> qError msgId "QADD: AUTH"
                    AM_QKEY_ -> qError msgId "QKEY: AUTH"
                    AM_QUSE_ -> qError msgId "QUSE: AUTH"
                    AM_QTEST_ -> qError msgId "QTEST: AUTH"
                    AM_QEND_ -> delMsg msgId
                    AM_EREADY_ -> notifyDel msgId err
                    AM_SRV_REQ -> logError "AM_SRV_REQ: unexpected stored message" >> delMsg msgId
                    AM_SRV_RESP -> notifyDel msgId err
                    AM_RJCT -> notifyDel msgId err
                _
                  -- for other operations BROKER HOST is treated as a permanent error (e.g., when connecting to the server),
                  -- the message sending would be retried
                  | temporaryOrHostError e -> do
                      let msgTimeout = case msgType of
                            AM_HELLO_ -> helloTimeout
                            AM_SRV_RESP -> serviceResponseTimeout
                            _ -> messageTimeout
                      expireTs <- addUTCTime (-msgTimeout) <$> liftIO getCurrentTime
                      expired <- msgExpired expireTs
                      if expired
                        then notifyDelMsgs msgId e expireTs
                        else do
                          when (serverHostError e) $ notify $ MWARN (unId msgId) e
                          retrySndMsg RIFast
                  | otherwise -> do
                      incSMPServerStat c userId server sentOtherErrs
                      -- a notice of the lease protocol is given up only when its queue is deleted and the device is
                      -- gone (AUTH, above): any other refusal does not say that the device left, and it is tried again
                      ifM leaseNotice (notify (MWARN (unId msgId) e) >> retrySndMsg RISlow) (notifyDel msgId err)
              where
                retrySndMsg riMode = do
                  -- a notice of a forced takeover that was cancelled is deleted from the queue while it is tried
                  -- here (abandonConnections): it is not tried again
                  dropped <- ifM leaseNotice (not <$> withStore' c (\db -> leaseNoticeWaits db connId msgId)) (pure False)
                  unless dropped $ do
                    withStore' c $ \db -> updatePendingMsgRIState db connId msgId riState
                    retrySndOp c $ loop riMode
            Right proxySrv_ -> do
              -- R-REPORT (E9vf3b; E8, task 322, (b)): an answer later than δ after the fence check makes the connection
              -- dirty. The router took the SEND, but not provably within δ: possible where nothing aborts the session (a
              -- proxy forwards it, SOCKS). When the clocks disagree, it counts as late. Stored before the delivery is
              -- deleted: an agent that stops in between finds the delivery when it starts (markPendingSendsDirty).
              readTVarIO leasedAt >>= mapM_ (\checkedAt -> do
                leaseTestAnswerWait c connId
                answeredAt <- liftIO getFenceTime
                unless (maybe False (<= fenceSendDeadline) $ fenceElapsed checkedAt answeredAt) markSendDirty)
              -- For tests only (E9vf7, leaseTestStopAfterGrant, off by default): the agent stops here after the router took
              -- the last part of a grant and before it recorded that, as when it stopped between the two.
              when (isJust lastGrantPart) $ whenM (readTVarIO $ leaseTestStopAfterGrant c) $
                atomically $ readTVar (leaseTestStopAfterGrant c) >>= \stop -> when stop retry
              case msgType of
                AM_CONN_INFO
                  | senderCanSecure queueMode -> notify (CON pqEncryption) >> setStatus Active
                  | otherwise -> setStatus Confirmed
                AM_CONN_INFO_REPLY -> setStatus Confirmed
                AM_RATCHET_INFO -> pure ()
                AM_HELLO_ -> do
                  withStore' c $ \db -> setSndQueueStatus db sq Active
                  case rq_ of
                    -- party initiating connection (in v1)
                    Just rq@RcvQueue {status} ->
                      -- it is unclear why subscribeQueue was needed here,
                      -- message delivery can only be enabled for queues that were created in the current session or subscribed
                      -- subscribeQueue c rq connId
                      --
                      -- If initiating party were to send CON to the user without waiting for reply HELLO (to reduce handshake time),
                      -- it would lead to the non-deterministic internal ID of the first sent message, at to some other race conditions,
                      -- because it can be sent before HELLO is received
                      -- With `status == Active` condition, CON is sent here only by the accepting party, that previously received HELLO
                      when (status == Active) $ do
                        incSMPServerStat c userId (qServer rq) connCompleted
                        notify $ CON pqEncryption
                    -- this branch should never be reached as receive queue is created before the confirmation,
                    _ -> logError "HELLO sent without receive queue"
                AM_A_MSG_ -> do
                  -- the last part of a grant to another device of the user was sent: the grant is done
                  leased_ <- atomically $ do
                    leased_ <- stateTVar (leaseGrantMsgs c) $ \m -> (M.lookup (connId, mId) m, M.delete (connId, mId) m)
                    -- a grant that is being put into the queue now can be this message
                    when (isNothing leased_) $ readTVar (leaseGrantsQueuing c) >>= \n -> when (n > 0) $ modifyTVar' (leaseSentMsgs c) $ S.insert (connId, mId)
                    pure leased_
                  forM_ leased_ $ \(leased, epoch) -> withStore' c $ \db -> deleteLeaseGrant db leased epoch
                  notify $ SENT mId proxySrv_
                AM_A_RCVD_ -> pure ()
                AM_QCONT_ -> pure ()
                AM_QADD_ -> pure ()
                AM_QKEY_ -> do
                  SomeConn _ conn <- withStore c (`getConn` connId)
                  cStats <- connectionStats c conn
                  notify $ SWITCH QDSnd SPConfirmed cStats
                AM_QUSE_ -> pure ()
                AM_QTEST_ -> withConnLockNotify c connId "runSmpQueueMsgDelivery AM_QTEST_" $ do
                  withStore' c $ \db -> setSndQueueStatus db sq Active
                  SomeConn _ conn <- withStore c (`getConn` connId)
                  case conn of
                    DuplexConnection cData' rqs sqs -> do
                      -- remove old snd queue from connection once QTEST is sent to the new queue
                      let addr = qAddress sq
                      case findQ addr sqs of
                        -- this is the same queue where this loop delivers messages to but with updated state
                        Just SndQueue {dbReplaceQueueId = Just replacedId, primary} ->
                          -- second part of this condition is a sanity check because dbReplaceQueueId cannot point to the same queue, see switchConnection'
                          case removeQP (\sq' -> dbQId sq' == replacedId && not (sameQueue addr sq')) sqs of
                            Nothing -> internalErr msgId "sent QTEST: queue not found in connection"
                            Just (sq', sq'' : sqs') -> do
                              checkSQSwchStatus sq' SSSendingQTEST
                              -- remove the delivery from the map to stop the thread when the delivery loop is complete
                              atomically $ TM.delete (qAddress sq') $ smpDeliveryWorkers c
                              withStore' c $ \db -> do
                                when primary $ setSndQueuePrimary db connId sq
                                deletePendingMsgs db connId sq'
                                deleteConnSndQueue db connId sq'
                              let sqs'' = sq'' :| sqs'
                                  conn' = DuplexConnection cData' rqs sqs''
                              cStats <- connectionStats c conn'
                              pure $ Just ("", connId, AEvt SAEConn $ SWITCH QDSnd SPCompleted cStats)
                            _ -> internalErr msgId "sent QTEST: there is only one queue in connection"
                        _ -> internalErr msgId "sent QTEST: queue not in connection or not replacing another queue"
                    _ -> internalErr msgId "QTEST sent not in duplex connection"
                AM_QEND_ -> withConnLockNotify c connId "runSmpQueueMsgDelivery AM_QEND_" $ do
                  SomeConn _ conn <- withStore c (`getConn` connId)
                  case conn of
                    DuplexConnection cData' rqs sqs -> do
                      let oldSq_ = removeQP (\sq' -> sndSwchStatus sq' == Just SSSendingQEND) sqs
                      -- On a connection to another device of the user the old queue is removed only when QEND was sent
                      -- to it, after all that it had: the other device reads the new queue only after QEND came on the
                      -- old one (holdForOldQueue), so that it reads the messages of this device in their order (E9f3;
                      -- E8, F18, Q2). Upstream removes it when QEND was sent to either queue.
                      sentToNew <- case oldSq_ of
                        Just (oldSq, _) | dbQId oldSq /= dbQId sq -> withStore' c (`connIsDevice` connId)
                        _ -> pure False
                      if sentToNew then pure Nothing else forM oldSq_ $ \case
                        (oldSq, sq'' : sqs') -> do
                          atomically $ TM.delete (qAddress oldSq) $ smpDeliveryWorkers c
                          -- On a connection to another device of the user every message that waits for the old queue
                          -- waits for the new one too, in the same order (copied at QADD, or sent to both): deleting
                          -- these deliveries loses no lease message (E9f3; E8, F11, Q5 and F16, 2). The older rotation
                          -- is refused there (checkDeviceRotation).
                          withStore' c $ \db -> do
                            deletePendingMsgs db connId oldSq
                            deleteConnSndQueue db connId oldSq
                          cStats <- connectionStats c $ DuplexConnection cData' rqs (sq'' :| sqs')
                          pure ("", connId, AEvt SAEConn $ SWITCH QDSnd SPCompleted cStats)
                        (_, []) -> pure ("", connId, AEvt SAEConn $ ERR $ INTERNAL "sent QEND: no remaining queue in connection")
                    _ -> internalErr msgId "QEND sent not in duplex connection"
                AM_EREADY_ -> pure ()
                AM_SRV_REQ -> logError "AM_SRV_REQ: unexpected stored message"
                AM_SRV_RESP -> notify $ SSENT mId proxySrv_
                AM_RJCT -> pure ()
              delMsgKeep (msgType == AM_A_MSG_) msgId
              where
                setStatus status = do
                  withStore' c $ \db -> do
                    setSndQueueStatus db sq status
                    when (isJust rq_) $ removeConfirmations db connId
  where
    notifyDelMsgs :: InternalId -> AgentErrorType -> UTCTime -> AM ()
    notifyDelMsgs msgId err expireTs = do
      notifyDel msgId $ MERR (unId msgId) err
      -- On a connection to another device of the user only this message expires here: a notice of the lease
      -- protocol can be among the messages after it, and it does not expire (leaseNotice). They are tried one by
      -- one, and each one that is not a notice expires when its turn comes.
      isDevice <- withStore' c (`connIsDevice` connId)
      msgIds_ <- if isDevice then pure [] else withStore' c $ \db -> do
        msgIds_ <- getExpiredSndMessages db connId sq expireTs
        forM_ msgIds_ $ \msgId' -> deleteSndMsgDelivery db connId sq msgId' False `catchAll_` pure ()
        pure msgIds_
      forM_ (L.nonEmpty msgIds_) $ \msgIds -> do
        notify $ MERRS (L.map unId msgIds) err
      incSMPServerStat' c userId server sentExpiredErrs (length msgIds_ + 1)
#if !defined(dbPostgres)
      resendExpiredGrants (msgId : msgIds_)
#endif
    delMsg :: InternalId -> AM ()
    delMsg = delMsgKeep False
    -- R-REPORT (E9vf3b): the connection is dirty, stored (it is reported after the notice of a forced takeover)
    markSendDirty :: AM ()
    markSendDirty = do
      atomically $ modifyTVar' (leaseSendsDirty c) $ S.insert connId
      withStore' c (`markConnSendDirty` connId)
    delMsgKeep :: Bool -> InternalId -> AM ()
    delMsgKeep keepForReceipt msgId = withStore' c $ \db -> do
      deleteSndMsgDelivery db connId sq msgId keepForReceipt
#if !defined(dbPostgres)
      -- The last part of a grant that was put into the queue before the agent started: leaseGrantMsgs may not have
      -- it yet (the delivery is resumed before the grants are, resumeLeaseGrants). In the transaction that removes
      -- the delivery: a grant with a last message that has its row and no delivery is sent (getLeaseGrantState).
      when keepForReceipt $ deleteLeaseGrantSent db connId (unId msgId)
#endif
#if !defined(dbPostgres)
    -- The last part of a grant to another device of the user expired (QUOTA, or the router of the device did not
    -- answer for the time of a message): the grant stays in the store (the device did not get it, and no device
    -- holds the connection), its entry of leaseGrantMsgs is removed, and its parts are put into the queue again
    -- (E9g2b). Before that the entry said "queued" until the agent started again, and the conversation stayed on no
    -- device. sendLeaseGrants finds the last message without its row (LGUnsent). A part before the last one that
    -- expires has no entry: the last part is behind it and expires too, then the grant is sent again.
    -- In a thread of its own, under the lock of the device connection as the other callers: not in this worker.
    resendExpiredGrants :: [InternalId] -> AM ()
    resendExpiredGrants expiredIds = do
      let expired = S.fromList $ map (\i -> (connId, unId i)) expiredIds
      resend <- atomically $ stateTVar (leaseGrantMsgs c) $ \m ->
        let (gone, rest) = M.partitionWithKey (\k _ -> S.member k expired) m in (not $ M.null gone, rest)
      when resend $ void . lift . forkIO . void . tryAllErrors' $
        withConnLock c connId "resendExpiredGrants" $
          withStore c (`getConn` connId) >>= \(SomeConn _ deviceConn) -> sendLeaseGrants c deviceConn
#endif
    notify :: forall e. AEntityI e => AEvent e -> AM ()
    notify cmd = atomically $ writeTBQueue subQ ("", connId, AEvt (sAEntity @e) cmd)
    notifyDel :: AEntityI e => InternalId -> AEvent e -> AM ()
    notifyDel msgId cmd = notify cmd >> delMsg msgId
    connError msgId = notifyDel msgId . ERR . (`CONN` "")
    qError msgId = notifyDel msgId . ERR . AGENT . A_QUEUE
    internalErr msgId s = do
      delMsg msgId
      pure $ Just ("", connId, AEvt SAEConn $ ERR $ INTERNAL s)

retrySndOp :: AgentClient -> AM () -> AM ()
retrySndOp c loop = do
  -- end... is in a separate atomically because if begin... blocks, SUSPENDED won't be sent
  atomically $ endAgentOperation c AOSndNetwork
  liftIO $ throwWhenInactive c
  atomically $ beginAgentOperation c AOSndNetwork
  loop

-- | Like 'withConnLock', but writes the returned 'ATransmission' to 'subQ'
-- after releasing the lock, preventing deadlock with agentSubscriber.
withConnLockNotify :: AgentClient -> ConnId -> Text -> AM (Maybe ATransmission) -> AM ()
withConnLockNotify c connId name action = do
  t_ <- withConnLock c connId name action
  forM_ t_ $ atomically . writeTBQueue (subQ c)

ackMessage' :: AgentClient -> Maybe AsyncCmdId -> ConnId -> AgentMsgId -> Maybe MsgReceiptInfo -> AM ()
ackMessage' c cmdId_ connId msgId rcptInfo_ = withConnLockNotify c connId "ackMessage" $ do
  SomeConn _ conn <- getHeldConn c connId "ackMessage"
  case conn of
    DuplexConnection {} -> ack $ sendRcpt conn
    RcvConnection {} -> ack $ pure ()
    SndConnection {} -> throwE $ CONN SIMPLEX "ackMessage"
    ContactConnection {} -> throwE $ CMD PROHIBITED "ackMessage: ContactConnection"
    NewConnection _ -> throwE $ CMD PROHIBITED "ackMessage: NewConnection"
  where
    ack :: AM () -> AM (Maybe ATransmission)
    ack afterAck =
      -- the stored message was delivered via a specific queue, the rest failed to decrypt and were already acknowledged
      withStore' c (\db -> setMsgUserAck db connId $ InternalId msgId) >>= \case
        Right (rq, srvMsgId) -> do
          -- a message from another device was acknowledged to the router when it was stored (processSMP): another
          -- acknowledgement would get NO_MSG, or its answer would be taken for the next message (the fence)
          t_ <- ifM (withStore' c (`connIsDevice` connId)) (pure Nothing) (ackQueueMessage c rq srvMsgId)
          afterAck
          t_ <$ del
        Left (SEMsgNotFound _) -> Nothing <$ del
        Left e -> throwE $ storeError e
    del :: AM ()
    del = withStore' c $ \db -> deleteMsg db connId (InternalId msgId) >> mapM_ (deleteCommand db) cmdId_
    sendRcpt :: Connection 'CDuplex -> AM ()
    sendRcpt (DuplexConnection cData _ sqs) = do
      msg@RcvMsg {msgType, msgReceipt} <- withStore c $ \db -> getRcvMsg db connId $ InternalId msgId
      case rcptInfo_ of
        Just rcptInfo -> do
          unless (msgType == AM_A_MSG_) . throwE $ CMD PROHIBITED "ackMessage: receipt not allowed"
          let RcvMsg {msgMeta = MsgMeta {sndMsgId}, internalHash} = msg
              rcpt = A_RCVD [AMessageReceipt {agentMsgId = sndMsgId, msgHash = internalHash, rcptInfo}]
          void $ enqueueMessages c cData sqs SMP.MsgFlags {notification = False} rcpt
        Nothing -> case (msgType, msgReceipt) of
          -- only remove sent message if receipt hash was Ok, both to debug and for future redundancy
          (AM_A_RCVD_, Just MsgReceipt {agentMsgId = sndMsgId, msgRcptStatus = MROk}) ->
            withStore' c $ \db -> deleteDeliveredSndMsg db connId $ InternalId sndMsgId
          _ -> pure ()

getConnectionQueueInfo' :: AgentClient -> NetworkRequestMode -> ConnId -> AM ServerQueueInfo
getConnectionQueueInfo' c nm connId = do
  SomeConn _ conn <- withStore c (`getConn` connId)
  case conn of
    DuplexConnection _ (rq :| _) _ -> getQueueInfo c nm rq
    RcvConnection _ rq -> getQueueInfo c nm rq
    ContactConnection _ rq -> getQueueInfo c nm rq
    SndConnection {} -> throwE $ CONN SIMPLEX "getConnectionQueueInfo"
    NewConnection _ -> throwE $ CMD PROHIBITED "getConnectionQueueInfo: NewConnection"

switchConnection' :: AgentClient -> NetworkRequestMode -> ConnId -> AM ConnectionStats
switchConnection' c nm connId =
  withConnLock c connId "switchConnection" $
    getHeldConn c connId "switchConnection" >>= \case
      SomeConn _ conn@(DuplexConnection cData rqs@(rq :| _rqs) _)
        | isJust (switchingRQ rqs) -> throwE $ CMD PROHIBITED "switchConnection: already switching"
        | otherwise -> do
            when (ratchetSyncSendProhibited cData) $ throwE $ CMD PROHIBITED "switchConnection: send prohibited"
            checkDeviceRotation c cData
            rq' <- withStore' c $ \db -> setRcvSwitchStatus db rq $ Just RSSwitchStarted
            switchDuplexConnection c nm Nothing conn rq'
      _ -> throwE $ CMD PROHIBITED "switchConnection: not duplex"

-- | A connection to another device of the user rotates its queues only in the rotation of agent version 8 and above,
-- where the sender secures the new queue: what waits for the old queue is copied to the new one at QADD, and every
-- later message goes to both, so each queue has the messages in their order. In the older rotation (QKEY, QUSE,
-- QTEST) a message that is sent between QADD and QUSE goes to the old queue only: its delivery is deleted when QTEST
-- is sent, and the receiver deletes the old queue when the first message comes to the new one. A notice of the lease
-- protocol (E9f3) would be lost and count as accepted, and moved to the new queue it would come after later messages of
-- the same device: the lease messages of a device are read in their order (E8, F16, 2: PARK-DONE, F13, F15). The
-- devices of a user run agents of this version, so the older rotation is refused there; the device that sends to the
-- new queue refuses it too (qAddMsg).
checkDeviceRotation :: AgentClient -> ConnData -> AM ()
checkDeviceRotation c ConnData {connId, connAgentVersion} =
  when (connAgentVersion < rpcAddressSMPAgentVersion) $
    whenM (withStore' c (`connIsDevice` connId)) $
      throwE $ CMD PROHIBITED "switchConnection: a connection to a device rotates only with agent version 8"

switchDuplexConnection :: AgentClient -> NetworkRequestMode -> Maybe AsyncCmdId -> Connection 'CDuplex -> RcvQueue -> AM ConnectionStats
switchDuplexConnection c nm cmdId_ (DuplexConnection cData@ConnData {connId, userId} rqs sqs) rq@RcvQueue {server, dbQueueId = DBEntityId dbQueueId, sndId} = do
  checkRQSwchStatus rq RSSwitchStarted
  clientVRange <- asks $ smpClientVRange . config
  -- try to get the server that is different from all queues, or at least from the primary rcv queue
  srvAuth@(ProtoServerWithAuth srv _) <- getNextSMPServer c userId $ map qServer (L.toList rqs) <> map qServer (L.toList sqs)
  srv' <- if srv == server then getNextSMPServer c userId [server] else pure srvAuth
  -- TODO [notications] possible improvement would be to create ntf credentials here, to avoid creating them after rotation completes.
  -- The problem is that currently subscription already exists, and we do not support queues with credentials but without subscriptions.
  (q, qUri, tSess, sessId, serviceId_) <- newRcvQueue c nm userId connId srv' clientVRange SCMInvitation False SMSubscribe
  let rq' = (q :: NewRcvQueue) {primary = True, dbReplaceQueueId = Just dbQueueId}
  rq'' <- withStore c $ \db -> addConnRcvQueue db connId rq' SMSubscribe
  lift $ addNewQueueSubscription c rq'' tSess sessId serviceId_
  void . enqueueMessages c cData sqs SMP.noMsgFlags $ QADD [(qUri, Just (server, sndId))]
  rq1 <- withStore' c $ \db -> setRcvSwitchStatus db rq (Just RSSendingQADD) <* mapM_ (deleteCommand db) cmdId_
  let rqs' = updatedQs rq1 rqs <> [rq'']
  connectionStats c $ DuplexConnection cData rqs' sqs

abortConnectionSwitch' :: AgentClient -> ConnId -> AM ConnectionStats
abortConnectionSwitch' c connId =
  withConnLock c connId "abortConnectionSwitch" $
    getHeldConn c connId "abortConnectionSwitch" >>= \case
      SomeConn _ (DuplexConnection cData rqs sqs) -> case switchingRQ rqs of
        Just rq
          | canAbortRcvSwitch cData rq -> do
              when (ratchetSyncSendProhibited cData) $ throwE $ CMD PROHIBITED "abortConnectionSwitch: send prohibited"
              -- multiple queues to which the connections switches were possible when repeating switch was allowed
              let (delRqs, keepRqs) = L.partition ((Just (dbQId rq) ==) . dbReplaceQId) rqs
              case L.nonEmpty keepRqs of
                Just rqs' -> do
                  rq' <- withStore' c $ \db -> do
                    mapM_ (setRcvQueueDeleted db) delRqs
                    setRcvSwitchStatus db rq Nothing
                  forM_ delRqs $ \RcvQueue {server, rcvId} -> enqueueCommand c "" connId (Just server) $ AInternalCommand $ ICDeleteRcvQueue rcvId
                  let rqs'' = updatedQs rq' rqs'
                      conn' = DuplexConnection cData rqs'' sqs
                  connectionStats c conn'
                _ -> throwE $ INTERNAL "won't delete all rcv queues in connection"
          | otherwise -> throwE $ CMD PROHIBITED "abortConnectionSwitch: no rcv queues left"
        _ -> throwE $ CMD PROHIBITED "abortConnectionSwitch: not allowed"
      _ -> throwE $ CMD PROHIBITED "abortConnectionSwitch: not duplex"

#if !defined(dbPostgres)
exportConnection' :: AgentClient -> ConnId -> AM ConnSnapshot
exportConnection' c connId = withConnLock c connId "exportConnection" $ do
  rqs :: [RcvQueue] <- withStore c (`getConn` connId) >>= \case
    SomeConn _ (DuplexConnection _ rqs _) -> pure $ L.toList rqs
    SomeConn cType _ -> throwE $ CONN SIMPLEX $ "exportConnection " <> show (connType cType)
  -- the snapshot and the change of the holder are one transaction
  snapshot <- liftEither <=< withStore c $ \db -> runExceptT $ do
    held <- liftIO $ getConnHolds db connId
    hasWork <- liftIO $ connHasWork db connId
    device <- liftIO $ getDeviceConn db connId
    case () of
      _
        | isJust device -> pure $ Left $ CMD PROHIBITED "exportConnection: device connection"
        | not held -> pure $ Left $ CONN NOT_HELD "exportConnection"
        | hasWork -> pure $ Left $ CMD PROHIBITED "exportConnection: messages or commands pending"
        | otherwise -> do
            snapshot <- ExceptT $ exportConnSnapshot db connId
            liftIO $ setConnHolds db connId False
            liftIO $ dropConnRatchet db connId
            liftIO $ createLeaseLog db connId LLExported noEpoch
            pure $ Right snapshot
  -- SMP has no command to unsubscribe: the queues stay subscribed at the router until the new holder
  -- subscribes (END), but this agent will not subscribe them again
  atomically $ removeSubscriptions c [connId] rqs
  pure snapshot

prepareDeviceConnection' :: AgentClient -> ConnId -> AM ()
prepareDeviceConnection' c connId = withConnLock c connId "prepareDeviceConnection" $ do
  SomeConn _ _ <- getHeldConn c connId "prepareDeviceConnection"
  withStore' c (`prepareDeviceConn` connId)

setDeviceConnection' :: AgentClient -> ConnId -> AM ()
setDeviceConnection' c connId = do
  confirmedBefore <- withConnLock c connId "setDeviceConnection" $ do
    SomeConn _ _ <- getHeldConn c connId "setDeviceConnection"
    withStore' c $ \db -> do
      confirmed <- maybe False (> 0) <$> getDeviceConn db connId
      setDeviceConn db connId currentLeaseVersion
      pure confirmed
  -- the other device asks for connections and takes them by force only after this (E8, #199 comment 521); not under
  -- the lock of the connection, which sending takes
  -- The confirmation comes after what this device knows of the leases (deviceLeaseState, E9f3). When the user
  -- confirmed the device before, they end with LMStateEnd, as after a resync: a message of this device that the other
  -- one could not decrypt is no longer missed there then. Not at the first confirmation: the device connection gets
  -- one message less there, and the leases of this device before it were not read by the other device (gap A, F7).
  deviceLeaseState c connId confirmedBefore >>= mapM_ (void . sendMessage' c connId PQEncOn SMP.noMsgFlags . smpEncode . DMLease)

sendDeviceMessage' :: AgentClient -> ConnId -> MsgFlags -> MsgBody -> AM (AgentMsgId, PQEncryption)
sendDeviceMessage' c connId msgFlags msg =
  withStore' c (`getDeviceConn` connId) >>= \case
    Just _ -> sendMessage' c connId PQEncOn msgFlags $ smpEncode $ DMClient msg
    Nothing -> throwE $ CMD PROHIBITED "sendDeviceMessage: not a device connection"

importConnection' :: AgentClient -> UserId -> ConnSnapshot -> AM ()
importConnection' c userId snapshot@ConnSnapshot {connId} = do
  withConnLock c connId "importConnection" $
    liftEither <=< withStore c $ \db -> runExceptT $ do
      exists <- liftIO $ checkConnExists db connId
      held <- liftIO $ getConnHolds db connId
      if exists && held
        then pure $ Left $ CONN DUPLICATE "importConnection"
        else do
          ExceptT $ importConnSnapshot db userId snapshot
          liftIO $ deleteConnLease db connId
          liftIO $ createLeaseLog db connId LLImported noEpoch
          pure $ Right ()
  subscribeConnection' c connId
  where
    checkConnExists db cId = isRight <$> getConn db cId
#endif

-- | The body of A_MSG for the client, or the lease message for the agent:
-- on a connection to another device of the user the body is a device message.
deviceMsgBody :: AgentClient -> ConnId -> MsgBody -> AM (Either LeaseMsg MsgBody)
deviceMsgBody c connId body =
  ifM
    (withStore' c (`connIsDevice` connId))
    (deviceHeard c connId >> either (\_ -> throwE $ AGENT $ A_MESSAGE "bad device message") (pure . fromDeviceMsg) (smpDecode body))
    (pure $ Right body)
  where
    fromDeviceMsg = \case
      DMClient body' -> Right body'
      DMLease leaseMsg -> Left leaseMsg

#if defined(dbPostgres)
processLeaseMsg :: AgentClient -> Connection c -> LeaseMsg -> AM ()
processLeaseMsg _ _ _ = pure ()

resumeLeaseGrants' :: AgentClient -> AM ()
resumeLeaseGrants' _ = pure ()

redeliverDeviceMsgs :: AgentClient -> AM ()
redeliverDeviceMsgs _ = pure ()

releaseConnections' :: AgentClient -> ConnId -> [ConnId] -> AM [ConnId]
releaseConnections' _ _ _ = pure []

deviceLeaseState :: AgentClient -> ConnId -> Bool -> AM [LeaseMsg]
deviceLeaseState _ _ _ = pure [LMConfirmed]

deviceHeard :: AgentClient -> ConnId -> AM ()
deviceHeard _ _ = pure ()

loadLeaseRequests :: DBStore -> AgentClient -> IO ()
loadLeaseRequests _ _ = pure ()

leaseReportOnSync :: AgentClient -> ConnId -> AM ()
leaseReportOnSync _ _ = pure ()

markStartSendsDirty :: DBStore -> IO ()
markStartSendsDirty _ = pure ()

restoreLeasesOnStart :: AgentClient -> AM' ()
restoreLeasesOnStart _ = pure ()

-- no grants without the lease tables: leaseGrantMsgs stays empty
deleteLeaseGrant :: DB.Connection -> ConnId -> Epoch -> IO ()
deleteLeaseGrant _ _ _ = pure ()

-- no connections to other devices: nothing was given to one
reclaimGrants :: AgentClient -> ConnId -> AM ()
reclaimGrants _ _ = pure ()
#else
-- | What this device knows of the leases of the user of a connection to another device, sent to it when the ratchet
-- of the connection was agreed again, and before each confirmation (E9f3; E8, F18, Q1): the epochs of the forced
-- takeovers (the start of the chain of the holder, the newest notice that was read, or what was kept of a connection
-- that was deleted here), the removal of the other device when it was removed here, the end of the state
-- (LMStateEnd, when withEnd), and then the confirmation. The other device can have lost a notice of a forced
-- takeover or of the removal that it could not decrypt; its lease fence stays closed until LMStateEnd comes (E8,
-- F19, (i): a plain LMConfirmed of an older build is not enough). They never expire (as every notice, see
-- runSmpQueueMsgDelivery).
deviceLeaseState :: AgentClient -> ConnId -> Bool -> AM [LeaseMsg]
deviceLeaseState c deviceConnId withEnd = withStore' c $ \db -> do
  forced <- getUserForcedEpochs db deviceConnId
  removed <- deviceConnForgotten db deviceConnId
  pure $ map (uncurry LMForced) forced <> [LMRemoved | removed] <> [LMStateEnd | withEnd] <> [LMConfirmed]

requestConnection' :: AgentClient -> UserId -> ConnId -> AM ()
requestConnection' c userId connId = do
  -- A request with an empty ID is read as LMStateEnd by the other devices (E9f3; E8, F20, Q1): it would end the loss
  -- of a message of this device there without the leases sent again. No connection has an empty ID.
  when (B.null connId) $ throwE $ CMD PROHIBITED "requestConnection: empty connection ID"
  -- and one that starts with reportMarker as LMReport (E9vf3b); no connection ID does
  when (reportMarker `B.isPrefixOf` connId || stateDoneMarker `B.isPrefixOf` connId) $ throwE $ CMD PROHIBITED "requestConnection: bad connection ID"
  -- the model's quarantine (E9f3b; E8, F11, Q1 (b)): a device whose router answered AUTH for a queue of a device does
  -- not ask for connections (Want, Request) while that device connection is there
  whenM (withStore' c (`getUserDevicesRcvAuth` userId)) $ throwE $ CMD PROHIBITED "requestConnection: a queue of a device connection is not at its router"
  -- R-RESTORE (E9vf10): not while the database restored here waits for what the devices know of the leases
  whenM (withStore' c (`getUserDevicesRcvRestored` userId)) $ throwE $ CMD PROHIBITED "requestConnection: the database was restored"
  -- the devices of this user only: the devices of another user of the agent must not learn of the connection
  (held, deviceConnIds) <- withStore' c $ \db -> do
    exists <- isRight <$> getConn db connId
    held <- getConnHolds db connId
    -- not to the devices that were removed (forgotten): they get no connections
    (exists && held,) <$> getUserMemberDeviceConnIds db userId
  -- not before every device that this one confirmed confirmed this one (E8, #199 comment 521): a request that
  -- a device drops can end with a forced takeover that it does not read. The client asks again when a device
  -- message comes (the confirmation comes before the first one after it).
  confirmed <- withStore' c (`userDevicesConfirmed` userId)
  -- A connection that this device gave with a grant that no device can get (its last part reached no router) comes
  -- back at once, as in takeConnectionForced' (E9g3; E8, F16): this device holds it again, subscribes behind the
  -- fence and the client gets LEASE True (withdrawGrant). Then no request is sent: the request would wait behind
  -- the parts of the grant in the same queue, and no device has the connection to give. No device learns of it,
  -- so it is done also before the devices confirmed this one.
  taken <- if held then pure False else fromRight False <$> tryAllErrors (withdrawGrant c connId)
  -- as after a grant that this device asked for (acceptGrant): the connection is given to another device only after
  -- this device sent, or after 10 seconds (grantConnection)
  when taken $ do
    ts <- liftIO getCurrentTime
    atomically $ modifyTVar' (leaseWanted c) $ M.insert connId (Just ts)
  unless (held || taken || not confirmed) $ do
    unless (null deviceConnIds) $ atomically $ modifyTVar' (leaseWanted c) $ M.insert connId Nothing
    forM_ deviceConnIds $ \deviceConnId -> sendLeaseRequest c deviceConnId connId

-- | Sends the request for the connection to the device, unless the device did not read the requests that it got
-- (E9q). A request stays in the queue of the device at the router until the device reads it, and the queue holds
-- 128 messages: a device that is offline for long had its queue filled with requests, and then the grants, notices
-- and copies of messages for it waited behind them. A message of the device says that it read its queue (it was
-- online), as far as this device can know: a device that is online answers the copies of the messages that the
-- client sends to it (DCMAck), and every grant and notice is a message. So, until a message of the device comes:
-- - a request for a connection goes again only 10 seconds after the request before it (three times), then twice
--   as long after each, 15 minutes at most (leaseRequestRepeat): the device has the request and reads it when it
--   comes back;
-- - at most leaseRequestsUnheard requests go to the device (16): a group is a request for each member. The ones
--   that do not go are deferred, and they go when a message of the device comes within 30 seconds
--   (leaseRequestDeferred, deviceHeard): the device that has the group gives the first connections, and the next
--   ones are asked for then; after a longer time the client asks again (it asks when a message of a device comes);
-- - past that limit a request goes as a probe, 15 minutes after the last request to the device, then twice as long
--   after each probe, 24 hours at most (leaseRequestProbeAfter; E9v5): a holder that is online, could not give the
--   connections when the requests came and sends nothing else to this device is asked again, so the requests of the
--   model stay fair (it sends a requester nothing but grants), at about 7 messages a day for a device that is offline.
-- A device that comes back reads the requests in its queue, and answers each one for a connection that it holds as
-- before (it gives it, or tries for 10 seconds, retryGrant); when it does not answer, the next request of this device
-- goes to it after the time above, or after the first message of it. The client asks again by its timers as before.
-- Stored (E9q3, storeLeaseRequest, loadLeaseRequests): the limits continue after a restart of the agent.
sendLeaseRequest :: AgentClient -> ConnId -> ConnId -> AM ()
sendLeaseRequest c deviceConnId connId = do
  AgentConfig {leaseRequestsUnheard, leaseRequestProbe} <- asks config
  now <- liftIO getCurrentTime
  goes <- atomically $ leaseRequestSlot c leaseRequestsUnheard leaseRequestProbe now deviceConnId connId
  when goes $ do
    void $ tryAllErrors $ storeLeaseRequest c deviceConnId connId
    void $ sendMessage' c deviceConnId PQEncOn SMP.noMsgFlags $ smpEncode $ DMLease $ LMReq connId

-- | The request that goes is stored as it was recorded (E9q3): the time and the number of the requests for the
-- connection, and the number of the probes to the device, so that the back-off, the limit and the probes continue after
-- a restart of the agent (loadLeaseRequests). Under the lock of the device connection, as a message of the device
-- (deviceHeard), so that the rows that a message of the device deletes are not written again from an older state.
-- Before the request is sent, as it is recorded in memory: a request whose sending fails counts as sent.
storeLeaseRequest :: AgentClient -> ConnId -> ConnId -> AM ()
storeLeaseRequest c deviceConnId connId =
  withConnLock c deviceConnId "storeLeaseRequest" $ do
    sent <- (M.lookup connId <=< M.lookup deviceConnId) <$> readTVarIO (leaseReqsSent c)
    probes <- M.lookup deviceConnId <$> readTVarIO (leaseReqsProbes c)
    withStore' c $ \db -> do
      forM_ sent $ \(ts, n) -> setLeaseRequestSent db deviceConnId connId ts n
      forM_ probes $ setLeaseRequestProbes db deviceConnId

-- | The requests to the other devices since a message of each came, and the probes, as they were stored (E9q3), when
-- the agent starts. The deferred requests are not stored: they wait 30 seconds for a message of the device, and the
-- client asks again for older ones.
loadLeaseRequests :: DBStore -> AgentClient -> IO ()
loadLeaseRequests st c = do
  (sent, probes) <- withTransaction st (\db -> (,) <$> getLeaseRequestsSent db <*> getLeaseRequestProbes db) `catchOwn'` \_ -> pure ([], [])
  atomically $ do
    writeTVar (leaseReqsSent c) $ M.fromListWith M.union [(d, M.singleton k (ts, n)) | (d, k, ts, n) <- sent]
    writeTVar (leaseReqsProbes c) $ M.fromList probes

-- | R-REPORT (E9vf3b; E8, task 322, (c)): when the agent starts, before the deliveries resume, the held leased
-- connections with a delivery waiting are marked dirty (markPendingSendsDirty). A failure is logged and does not stop
-- the agent, as loadLeaseRequests.
markStartSendsDirty :: DBStore -> IO ()
markStartSendsDirty st = do
  r <- (Right <$> withTransaction st markPendingSendsDirty) `catchOwn'` (pure . Left)
  case r of
    Right connIds
      | null connIds -> pure ()
      | otherwise -> logInfo $ "lease: " <> tshow (length connIds) <> " connections with deliveries waiting at the start are dirty"
    Left e -> logError $ "lease: the connections with deliveries waiting at the start were not marked dirty: " <> tshow e

-- | R-RESTORE (E9vf10; E8, followups §11.1; Kacper, 2026-12-31, task 105 comment 974): a database that the agent finds
-- restored or imported starts in quarantine and drops every lease that it holds, before anything else, as LeaseX's
-- QuarExit does. Quarantine alone is not enough: a cooperative grant that this device made after the backup changes
-- epochs, not forced chains, so nothing that the other devices send back reveals it (LeaseXR, mode "quar": two writers;
-- mode "drop": none).
--
-- What is detected (leaseStoreRestored below): the chat marked the database when it imported it (an archive, or a
-- migration from another device: markLeaseStoreRestored), or the database does not have the ID that the agent wrote
-- beside it when it started last. The ID is new at every start, so a copy of the database from an earlier run of the
-- agent, put in place of the file, is found. Not detected: a copy taken during the last run before it is put back, and
-- a copy of the whole directory with the identity file (that is R-CONFIRM, a draft).
--
-- On a restore, in one transaction, for each user with a confirmed device connection (a user without one keeps its
-- connections: no other device of it can hold them, as an upstream import):
-- - every connection that the database holds (not the device connections) is not held, its ratchet is deleted and its
--   deliveries that wait are deleted (the outbox: they were encrypted with the ratchet of the backup, and message
--   numbers that the device used after the backup can be in them); the client gets MERR for each and LEASE False;
-- - a forced takeover of this device that did not end is stopped, and its notices that wait are deleted, as when the
--   device leaves (abandonConnections): it may have ended after the backup, and the connection been given on in its
--   chain, so ending it again would make a second holder in that chain;
-- - every confirmed device connection is in quarantine (rcv_restored, rcv_lost): the fence stays closed, and this device
--   asks for no connection and takes none by force, until that device sent what it knows of the leases again after new
--   keys were agreed (LMStateEnd; the E9f3 catch-up, from each device, not from one), or the user forgot the device.
-- Then, for each device connection in quarantine, the agreement of new keys is started (the pairwise ratchets were
-- restored too, and it makes the device send its leases again). The connections come back by a request or a forced
-- takeover, by the usual steps. The routers and the peers see only what a forced takeover away from this device shows.
restoreLeasesOnStart :: AgentClient -> AM' ()
restoreLeasesOnStart c = do
  let st = agentClientStore c
      path = leaseStoreFilePath st
  g <- asks random
  newId <- atomically $ C.randomBytes 16 g
  r <- liftIO $ (Right <$> leaseStoreRestored st path newId) `catchOwn'` (pure . Left)
  case r of
    Left e -> logError $ "lease: the restore check failed: " <> tshow e
    Right Nothing -> pure ()
    Right (Just (why, stops, merrs)) -> do
      logWarn $ "lease: the database was restored (" <> why <> "): " <> tshow (length stops) <> " connections are not held"
      atomically $ do
        forM_ stops $ uncurry (stopHoldingQueues c)
        forM_ merrs $ \(connId, mId) -> writeTQueue (leaseQ c) ("", connId, AEvt SAEConn $ MERR mId $ CONN NOT_HELD "restored")
  -- also after a crash between the restore and this step
  resyncIds <- either (const []) id <$> tryAllErrors' (withStore' c getDeviceConnsRestoredResync)
  forM_ resyncIds $ \deviceConnId -> do
    r' <- tryAllErrors' $ do
      SomeConn _ conn <- withStore c (`getConn` deviceConnId)
      let ConnData {pqSupport} = toConnData conn
      void $ synchronizeRatchet' c deviceConnId pqSupport True
      withStore' c $ \db -> setDeviceRcvRestored db deviceConnId 2
    either (\e -> logError $ "lease: the agreement of new keys with a device after the restore did not start: " <> tshow e) pure r'

-- | The restore check and, on a restore, the drop (see restoreLeasesOnStart). The identity file gets the new ID before
-- the transaction and keeps only it after: a crash in between leaves both, so neither the old database nor the new one
-- is taken for a restore. A file that cannot be read is logged by the caller, and nothing is dropped.
leaseStoreRestored :: DBStore -> FilePath -> ByteString -> IO (Maybe (Text, [(ConnId, [RcvQueue])], [(ConnId, AgentMsgId)]))
leaseStoreRestored st path newId = do
  fileIds <- either (E.throwIO . userError) pure =<< readLeaseIdFile path
  marked <- leaseStoreMarked path
  writeLeaseIdFile path $ fileIds <> [newId]
  r <- withTransaction st $ \db -> do
    dbId_ <- getLeaseDbId db
    let why_
          | marked = Just "imported"
          | otherwise = case dbId_ of
              Nothing
                | null fileIds -> Nothing
                | otherwise -> Just "no identity in the database"
              Just dbId
                | dbId `elem` fileIds -> Nothing
                | null fileIds -> Just "no identity file"
                | otherwise -> Just "another identity"
    setLeaseDbId db newId
    forM why_ $ \why -> do
      (stops, merrs) <- dropRestoredLeases db
      pure (why, stops, merrs)
  writeLeaseIdFile path [newId]
  when marked $ clearLeaseStoreMarked path
  pure r

-- | R-RESTORE, the drop (see restoreLeasesOnStart), in the transaction of the check.
dropRestoredLeases :: DB.Connection -> IO ([(ConnId, [RcvQueue])], [(ConnId, AgentMsgId)])
dropRestoredLeases db = do
  -- only the users with other devices: a user without them has no lease to give up and no device to get it back from
  -- (an import of a single-device profile, as upstream, keeps its connections)
  userIds <- filterM (fmap (not . null) . getUserDeviceConnIds db) =<< getLeaseUserIds db
  dropped <- fmap concat . forM userIds $ \userId -> do
    connIds <- getUserConnIdsAll db userId
    fmap catMaybes . forM connIds $ \connId -> do
      lease@ConnLease {holds, epoch} <- getConnLease db connId
      isDevice <- isJust <$> getDeviceConn db connId
      if holds && not isDevice
        then do
          setConnLease db connId (lease {holds = False} :: ConnLease)
          dropConnRatchet db connId
          conn_ <- getConn db connId
          mIds <- clearOutbox connId conn_
          createLeaseLog db connId LLRestored epoch
          pure $ Just ((connId, heldRcvQueues conn_), map (connId,) mIds)
        else pure Nothing
  forcing <- filter ((`elem` userIds) . snd) <$> getUnfinishedForces db
  cancelled <- fmap catMaybes . forM forcing $ \(connId, userId) -> do
    lease@ConnLease {holds, epoch, fe} <- getConnLease db connId
    if not holds && epoch == fe
      then do
        setConnLease db connId (lease {fe = noEpoch} :: ConnLease)
        createLeaseLog db connId LLRestored epoch
        pure $ Just (userId, connId, epoch)
      else pure Nothing
  forM_ cancelled $ \(userId, connId, epoch) -> do
    deviceConnIds <- getUserDeviceConns db userId
    forM_ deviceConnIds $ \deviceConnId ->
      getConn db deviceConnId >>= \case
        Right (SomeConn _ (DuplexConnection _ _ sqs)) -> do
          mIds <- getUndeliveredMsgIdsWith db deviceConnId $ A_MSG $ smpEncode $ DMLease $ LMForced connId epoch
          forM_ mIds $ \mId -> forM_ sqs $ \sq -> deleteSndMsgDelivery db deviceConnId sq (InternalId mId) False
        _ -> pure ()
  void $ setRestoredDeviceConns db
  pure (map fst dropped, concatMap snd dropped)
  where
    clearOutbox connId conn_ = do
      let sqs :: [SndQueue]
          sqs = case conn_ of
            Right (SomeConn _ (DuplexConnection _ _ sqs')) -> L.toList sqs'
            Right (SomeConn _ (SndConnection _ sq)) -> [sq]
            _ -> []
      -- a message has a delivery for each send queue
      mIds :: [Int64] <- S.toList . S.fromList . map fst <$> getPendingSndMsgs db connId
      forM_ mIds $ \mId -> forM_ sqs $ \sq -> deleteSndMsgDelivery db connId sq (InternalId mId) False
      pure mIds

-- | Whether the request for the connection goes to the device now, recorded when it goes; or deferred, when the
-- device got as many requests as it may get without a message of it and no probe is due (see sendLeaseRequest).
leaseRequestSlot :: AgentClient -> Int -> NominalDiffTime -> UTCTime -> ConnId -> ConnId -> STM Bool
leaseRequestSlot c maxUnheard probe now deviceConnId connId = do
  sent <- M.findWithDefault M.empty deviceConnId <$> readTVar (leaseReqsSent c)
  probes <- M.findWithDefault 0 deviceConnId <$> readTVar (leaseReqsProbes c)
  let prev = M.lookup connId sent
      due = maybe True (\(t, n) -> diffUTCTime now t >= leaseRequestRepeat n) prev
      unheard = sum $ map snd $ M.elems sent
      lastSent = maximum $ map fst $ M.elems sent
      probeDue = not (M.null sent) && diffUTCTime now lastSent >= leaseRequestProbeAfter probe probes
      record = do
        modifyTVar' (leaseReqsSent c) $ M.insert deviceConnId $ M.insert connId (now, maybe 1 ((+ 1) . snd) prev) sent
        modifyTVar' (leaseReqsDeferred c) $ M.adjust (M.delete connId) deviceConnId
        pure True
  if not due
    then pure False
    else
      if unheard < maxUnheard
        then record
        else
          if probeDue
            then modifyTVar' (leaseReqsProbes c) (M.insert deviceConnId $ probes + 1) >> record
            else False <$ modifyTVar' (leaseReqsDeferred c) (M.insertWith M.union deviceConnId $ M.singleton connId now)

-- | The time after the last request to a device after which a request goes to it as a probe, past the limit of the
-- requests without a message of the device, by the number of the probes since then (E9v5): the configured time
-- (15 minutes) after the last request, then twice as long after each probe, 24 hours at most.
leaseRequestProbeAfter :: NominalDiffTime -> Int -> NominalDiffTime
leaseRequestProbeAfter probe n = min nominalDay $ probe * 2 ^ n

-- | The time after which a request for a connection goes to a device again while no message of the device came
-- since the request before it, by the number of the requests (E9q): 10 seconds after each of the first three, as
-- the client asks again while it waits (every 11 seconds; a holder tries for 10 seconds to give the connection,
-- retryGrant), then twice as long after each one, 15 minutes at most.
leaseRequestRepeat :: Int -> NominalDiffTime
leaseRequestRepeat n = min 900 $ leaseRequestKept * 2 ^ max 0 (n - 3)

-- | How long a request that did not go to a device waits for a message of the device (E9q).
leaseRequestDeferred :: NominalDiffTime
leaseRequestDeferred = 30

-- | A message of another device of the user came (E9q): the device read its queue, and the requests of this device
-- go to it again (sendLeaseRequest). The requests that were deferred in the last 30 seconds go now, for the
-- connections that this device still waits for (it asked and did not get them) and does not hold. In a thread of
-- their own: this runs under the lock of the device connection, as each message of the device, and sending to the
-- device takes it.
deviceHeard :: AgentClient -> ConnId -> AM ()
deviceHeard c deviceConnId = do
  (counted, deferred) <- atomically $ do
    counted <- (||) <$> (M.member deviceConnId <$> readTVar (leaseReqsSent c)) <*> (M.member deviceConnId <$> readTVar (leaseReqsProbes c))
    modifyTVar' (leaseReqsSent c) $ M.delete deviceConnId
    modifyTVar' (leaseReqsProbes c) $ M.delete deviceConnId
    (counted,) <$> stateTVar (leaseReqsDeferred c) (\m -> (maybe [] M.assocs $ M.lookup deviceConnId m, M.delete deviceConnId m))
  -- the stored counts too (E9q3); only when there were any, not on every message of the device
  when counted $ void $ tryAllErrors $ withStore' c (`deleteLeaseRequests` deviceConnId)
  now <- liftIO getCurrentTime
  let connIds = [connId | (connId, t) <- deferred, diffUTCTime now t < leaseRequestDeferred]
  unless (null connIds) $ void . lift . forkIO . void . tryAllErrors' $ resendLeaseRequests c deviceConnId connIds

-- | The deferred requests: for the connections that this device still waits for (it asked and did not get them),
-- requestConnection' asks again, with all its checks (the connection is not held here, the devices confirmed this
-- one, the device is a device of the profile and was not removed). The other devices get the request too, by the
-- same limits (sendLeaseRequest), as when the client asks again.
resendLeaseRequests :: AgentClient -> ConnId -> [ConnId] -> AM ()
resendLeaseRequests c deviceConnId connIds =
  withStore c (`getConn` deviceConnId) >>= \(SomeConn _ deviceConn) -> do
    let ConnData {userId} = toConnData deviceConn
    forM_ connIds $ \connId -> do
      wanted <- M.lookup connId <$> readTVarIO (leaseWanted c)
      when (wanted == Just Nothing) $ void $ tryAllErrors $ requestConnection' c userId connId

-- | The connection to another device of the user is deleted (the device left the profile, or was removed): the
-- connections that this device gave to it with grants that no router took come back to this device, with the
-- state that the grant carries. Without this a device that comes online, finds the request of a device that was
-- removed in the meantime and grants it, loses the connection for all devices (Kacper, 2026-12-18; chat test
-- testDeviceRemovedWithRequest). Not part of the lease protocol that is model-checked (E8): there a device that is
-- removed is not modelled.
--
-- E9vf7: the guard of withdrawGrant. A grant that is still in the store is not one that the device did not get: the
-- agent can stop after the router took its last part and before it recorded that (the grant then waits in the queue
-- again, LGQueued), the last part can be at the router while the worker waits for the answer, and a try that ended with
-- a timeout may have reached the router. The device may have accepted such a grant and sent with the connection;
-- taking it back here would give this device the connection with the ratchet of the grant, which the device may have
-- used, while the device may still hold it. A grant is taken back only when it is known that no copy of its last part
-- reached a router, in one transaction under the locks of the device connection (as everything that puts a grant into
-- its queue) and of the connection, and only when all of this holds:
-- - the grant was made in this run of the agent (leaseGrantsOwn), to this device connection, with this epoch;
-- - the lease is as the grant left it: not held, the epoch of the grant, no forced takeover of another device was seen
--   since (fs <= fe), and this device did not leave the profile;
-- - and one of:
--   (a) the check of withdrawGrant: the device connection has one queue, and its first message that waits to be
--       delivered has a number below lastId + parts. Then some part of the grant was given to no router in any copy,
--       and it is not the one that the worker is trying. The deliveries of the parts that wait are deleted with the
--       grant: they are not delivered also when the connection is deleted after its deliveries (waitDelivery);
--   (b) no message was put into the queue of the device connection since the grant was made (its parts were not);
--   (c) the message with the last part was recorded, its delivery ended without the router taking it (the router
--       refused it for good, or it expired: LGUnsent), and no try of the last part of this grant, in any copy, ended
--       with an error after which the router may have it (leaseGrantsUnclear, sendNotTaken).
-- Otherwise the grant is deleted and the connection stays with no holder on this device: the client takes it by force
-- (the chat does when the device says that it left, getConnsGrantedTo; and for a lost device, forgetDevice), with the
-- notices of the takeover and the keys agreed again with the peer.
-- Precondition (E8, task 315): this runs only after the message of the device that says that it left was read, or for
-- a device that never got a grant. The guard fs <= fe covers only the notices that were read: a notice of a forced
-- takeover of that device that was not read is not covered once its connection is deleted. A path that deletes a
-- device connection without reading it to the end would break this.
reclaimGrants :: AgentClient -> ConnId -> AM ()
reclaimGrants c deviceConnId = do
  grants <- withStore' c (`getLeaseGrants` deviceConnId)
  forM_ grants $ \LeaseGrant {connId, epoch = epoch@(Epoch n _), snapshot} -> void . tryAllErrors $ do
    g <- asks random
    newDeviceId <- atomically $ C.randomBytes 16 g
    taken_ <- withConnLock c deviceConnId "reclaimGrants" $ withConnLock c connId "reclaimGrants" $ do
      own_ <- M.lookup connId <$> readTVarIO (leaseGrantsOwn c)
      withStore c $ \db -> runExceptT $ do
        lease@ConnLease {holds, epoch = known, fe, fs} <- liftIO $ getConnLease db connId
        grantState <- liftIO $ getLeaseGrantState db connId epoch
        lastMsg_ <- liftIO $ getLeaseGrantMsg db connId epoch
        pending <- liftIO $ getPendingSndMsgs db deviceConnId
        lastNow <- liftIO $ getLastInternalId db deviceConnId
        sq_ <- liftIO $ either (const Nothing) singleSndQueue <$> getConn db deviceConnId
        -- read after the state of the grant: a try of its last part is recorded there before its delivery ends
        unclear <- liftIO $ S.member (connId, epoch) <$> readTVarIO (leaseGrantsUnclear c)
        liftIO $ deleteLeaseGrantTo db connId deviceConnId
        SomeConn _ conn <- ExceptT $ getConn db connId
        let ConnData {userId} = toConnData conn
        left <- liftIO $ userLeft db userId
        -- Nothing: a copy of the last part may have reached a router. Just: no copy did, with the parts that wait in
        -- the queue of the device connection (a), the first waiting message, and its send queue.
        let notSent_ :: Maybe (Maybe (SndQueue, Int64, [Int64]))
            notSent_ = case own_ of
              Just (ownDevice, ownEpoch, lastId)
                | ownDevice == deviceConnId && ownEpoch == epoch -> case (sq_, pending) of
                    (Just sq, (headId, _) : _)
                      | headId < lastId + grantMsgCount snapshot ->
                          Just $ Just (sq, headId, map fst $ filter (grantPartOf connId epoch . snd) pending)
                    _
                      | lastNow == lastId -> Just Nothing
                      | isJust lastMsg_ && grantState == LGUnsent && not unclear -> Just Nothing
                      | otherwise -> Nothing
              _ -> Nothing
        case (notSent_, smpDecode snapshot) of
          -- not after the notice of a forced takeover of another device (fs > fe): that device has the connection.
          -- Its epoch can be below the epoch of the grant, so the epoch alone does not say it.
          (Just parts_, Right snap) | not holds && known == epoch && fs <= fe && not left -> do
            ExceptT $ importConnSnapshot db userId snap
            liftIO $ do
              deleted <- case parts_ of
                Just (sq, headId, partIds) -> do
                  forM_ partIds $ \mId -> deleteSndMsgDelivery db deviceConnId sq (InternalId mId) False
                  -- the worker took the first waiting message from the queue already (or will not find it)
                  pure $ length $ filter (/= headId) partIds
                Nothing -> pure 0
              deviceId <- getOrCreateDeviceId db userId newDeviceId
              let epoch' = Epoch (n + 1) deviceId
              setConnLease db connId (lease {holds = True, epoch = epoch'} :: ConnLease)
              createLeaseLog db connId LLForced epoch'
              pure $ Just deleted
          _ -> pure Nothing
    atomically $ do
      modifyTVar' (leaseGrantMsgs c) $ M.filterWithKey (\(d, _) (leased, _) -> not (d == deviceConnId && leased == connId))
      modifyTVar' (leaseGrantsUnclear c) $ S.delete (connId, epoch)
    forM_ taken_ $ \deleted -> do
      atomically $ do
        modifyTVar' (leaseGrantsOwn c) $ M.delete connId
        -- the deliveries that were deleted are not taken by the worker (submitPendingMsg began one for each)
        replicateM_ deleted $ endAgentOperation c AOMsgDelivery
      -- As after withdrawGrant and acceptGrant (E9vf7b; E8, task 315, R-SUB-HELD): in a thread of its own, as this runs
      -- inside the deletion of the device connection, where the full fence check would wait for the thread that
      -- processes the messages; and under the lock of the connection, only while this device has it.
      void . lift . forkIO $ subscribeIfHeld c connId "reclaimGrants"

takeConnectionForced' :: AgentClient -> UserId -> ConnId -> AM Bool
takeConnectionForced' c userId connId = do
  -- not before every device that this one confirmed confirmed this one (E8, #199 comment 521): its notice would be
  -- dropped there
  unlessM (withStore' c (`userDevicesConfirmed` userId)) $ throwE $ CMD PROHIBITED "takeConnectionForced: a device did not confirm this one yet"
  -- not on a device that left the profile (it read its removal, abandonConnections): it has no devices to notify,
  -- and what it does not have is on the devices of the profile
  whenM (withStore' c (`userLeft` userId)) $ throwE $ CMD PROHIBITED "takeConnectionForced: this device left the profile"
  -- the model's quarantine (E9f3b; E8, F11, Q1 (b), ForceTake needs ~quar): its epochs can be stale, a notice of
  -- another device may be lost
  whenM (withStore' c (`getUserDevicesRcvAuth` userId)) $ throwE $ CMD PROHIBITED "takeConnectionForced: a queue of a device connection is not at its router"
  -- R-RESTORE (E9vf10): its epochs and chains can be those of the backup
  whenM (withStore' c (`getUserDevicesRcvRestored` userId)) $ throwE $ CMD PROHIBITED "takeConnectionForced: the database was restored"
  -- A connection that this device gave with a grant that no device can get comes back without a takeover: this
  -- device holds it then, and nothing is started below (E9g3).
  withdrawn <- fromRight False <$> tryAllErrors (withdrawGrant c connId)
  g <- asks random
  newDeviceId <- atomically $ C.randomBytes 16 g
  started <- withConnLock c connId "takeConnectionForced" $ withStore' c $ \db -> do
    lease@ConnLease {holds, epoch = epoch@(Epoch n _), fe} <- getConnLease db connId
    -- Not a connection that this device does not have (the client knows more connections than the agent has: from
    -- the copy of the profile, and from the lists of other devices): it could not use it, and the device that has
    -- it would be forced away (E8, F9). A lease that says "not held" can be there without the connection: it stays
    -- after the connection was deleted, until a user is deleted.
    known <- isRight <$> getConn db connId
    if holds || not known
      then pure Nothing
      else do
        deviceId <- getOrCreateDeviceId db userId newDeviceId
        -- a takeover of this device that did not end keeps its epoch: the notices with it may be out already
        let epoch' = if epoch == fe && epochDev epoch == deviceId && n > 0 then epoch else Epoch (n + 1) deviceId
        -- R-CHAIN: a grant of an older chain is not accepted after this (fs), the epoch is the forced one (fe)
        setConnLease db connId (lease {holds = False, epoch = epoch', fe = epoch', fs = epoch'} :: ConnLease)
        createLeaseLog db connId LLForcing epoch'
        pure $ Just epoch'
  forM_ started $ startForce c userId connId
  pure $ withdrawn || isJust started

-- | E9g3 (#228). Takes back the grant of the connection that this device made, when the device that it is for
-- cannot get it: the last part of the grant was not given to a router and is not being sent. This device then
-- holds the connection again, with the state that the grant carries (its own state when it made the grant: no
-- device used the connection since) and with a new epoch, as if it had not made the grant. No notice and no
-- wait are needed: the other device has some parts at most, and a grant is accepted only with all its parts.
--
-- Why this is needed: the parts wait behind the full queue of a device that is offline (QUOTA), the notice of a
-- forced takeover would wait behind them, and a takeover ends only when the routers accepted its notices and they
-- aged (finishForce; E8, F10). So a takeover could not end before the other device was online.
--
-- The grant is taken back only when all of this holds, in one transaction and under the locks of the device
-- connection (as everything that puts a grant into its queue) and of the connection:
-- - the grant is still in the store (its last part is not recorded as sent), and it was made in this run of the
--   agent (leaseGrantsOwn): after a restart the parts can be in the queue twice (resumeLeaseGrants), and what was
--   sent of the first copy is not known;
-- - the lease is as the grant left it: not held, the epoch of the grant, and no forced takeover of another device
--   was seen since (fs <= fe);
-- - this device did not leave the profile;
-- - the device connection has one queue to send to, and its first message that waits to be delivered has a number
--   below lastId + parts, where lastId is the last message of the device connection when the grant was made. The
--   messages are delivered in the order of their numbers and the worker has the first waiting one at most, so
--   fewer than `parts` messages after lastId were given to the router, counting the one that is being tried now:
--   some part of the grant was given to no router in any of its copies, and it is not the one being tried.
-- Then the deliveries of all parts of the grant that wait are deleted with the grant. The part that the worker has
-- in memory, if any, is still sent: it is not the last one.
withdrawGrant :: AgentClient -> ConnId -> AM Bool
withdrawGrant c connId =
  M.lookup connId <$> readTVarIO (leaseGrantsOwn c) >>= \case
    Nothing -> pure False
    Just (deviceConnId, ownEpoch, lastId) -> do
      g <- asks random
      newDeviceId <- atomically $ C.randomBytes 16 g
      withdrawn_ <- withConnLock c deviceConnId "withdrawGrant" $ withConnLock c connId "withdrawGrant" $ withStore c $ \db -> runExceptT $ do
        grant_ <- liftIO $ getLeaseGrant db connId
        lease@ConnLease {holds, epoch = known, fe, fs} <- liftIO $ getConnLease db connId
        pending <- liftIO $ getPendingSndMsgs db deviceConnId
        sq_ <- singleSndQueue <$> ExceptT (getConn db deviceConnId)
        case (grant_, sq_, pending) of
          (Just (toConnId, grantEpoch@(Epoch n _), snapshot), Just sq, (headId, _) : _)
            | toConnId == deviceConnId && grantEpoch == ownEpoch && not holds && known == grantEpoch && fs <= fe && headId < lastId + grantMsgCount snapshot -> do
                SomeConn _ conn <- ExceptT $ getConn db connId
                let ConnData {userId} = toConnData conn
                left <- liftIO $ userLeft db userId
                case smpDecode snapshot of
                  Right snap | not left -> do
                    ExceptT $ importConnSnapshot db userId snap
                    liftIO $ do
                      let partIds = map fst $ filter (grantPartOf connId grantEpoch . snd) pending
                      forM_ partIds $ \mId -> deleteSndMsgDelivery db deviceConnId sq (InternalId mId) False
                      deleteLeaseGrant db connId grantEpoch
                      deviceId <- getOrCreateDeviceId db userId newDeviceId
                      let epoch' = Epoch (n + 1) deviceId
                      setConnLease db connId (lease {holds = True, epoch = epoch'} :: ConnLease)
                      createLeaseLog db connId LLWithdrawn epoch'
                      -- the worker took the first waiting message from the queue already (or will not find it)
                      pure $ Just $ length $ filter (/= headId) partIds
                  _ -> pure Nothing
          _ -> pure Nothing
      forM_ withdrawn_ $ \deleted -> do
        atomically $ do
          modifyTVar' (leaseGrantsOwn c) $ M.delete connId
          modifyTVar' (leaseGrantMsgs c) $ M.filterWithKey (\(d, _) (leased, _) -> not (d == deviceConnId && leased == connId))
          -- the deliveries that were deleted are not taken by the worker (submitPendingMsg began one for each)
          replicateM_ deleted $ endAgentOperation c AOMsgDelivery
        -- As when a grant is accepted (acceptGrant; E8, F12, Q3): a holder subscribes only while its fence is open.
        void . lift . forkIO $ subscribeIfHeld c connId "withdrawGrant"
      pure $ isJust withdrawn_

-- | Subscribes the queues of a connection that came to this device (a grant was accepted, withdrawn or taken back),
-- and tells the client (E8, F12, Q3 and task 315, R-SUB-HELD). Run in a thread of its own: the full check of the fence
-- waits for the thread that processes the messages, which takes the locks of the connections.
-- 1. R-FENCE is checked in full before the lock is taken, with its result ignored: it opens the window that the
--    subscription checks under the lock (subscribeQueues_). A device that has not read the notice of a takeover of
--    another device would end the subscription of the device that holds the connection.
-- 2. Under the lock of the connection, and only while this device has it: a grant of this connection to another device
--    takes the same lock (grantConnection), so it waits for the answer of the router to this subscription. Without it
--    this subscription could reach the router after the subscription of the device that got the connection next, the
--    router would end that one (END), and that device would get no messages.
-- 3. LEASE True when the queues are subscribed or will be later (a temporary error, also a closed fence), nothing when
--    the connection was given or taken before the lock was taken, and ERR otherwise.
subscribeIfHeld :: AgentClient -> ConnId -> Text -> AM' ()
subscribeIfHeld c connId tag = do
  -- the test knob (E9vf7b, leaseTestHeldDelay), used once
  testDelay <- atomically $ readTVar (leaseTestHeldDelay c) >>= \case
    Just (cId, d) | cId == connId -> d <$ writeTVar (leaseTestHeldDelay c) Nothing
    _ -> pure 0
  when (testDelay > 0) $ threadDelay testDelay
  void $ leaseFenceOpen c fenceSend connId
  r <- tryAllErrors' $ withConnLock c connId (tag <> " subscribe") $
    ifM (withStore' c (`connHeld` connId)) (True <$ subscribeConnection' c connId) (pure False)
  let leaseEvt_ = case r of
        Right True -> Just $ LEASE True
        Right False -> Nothing
        Left e -> Just $ if temporaryOrHostError e then LEASE True else ERR e
  forM_ leaseEvt_ $ \leaseEvt -> atomically $ writeTQueue (leaseQ c) ("", connId, AEvt SAEConn leaseEvt)

-- | The send queue of a connection that has one.
singleSndQueue :: SomeConn -> Maybe SndQueue
singleSndQueue = \case
  SomeConn _ (DuplexConnection _ _ (sq :| sqs)) | null sqs -> Just sq
  _ -> Nothing

-- | The number of the messages that carry the grant with this snapshot (sendLeaseGrants).
grantMsgCount :: ByteString -> Int64
grantMsgCount s = fromIntegral $ max 1 $ (B.length s + grantPartSize - 1) `div` grantPartSize

-- | The message (the body of a waiting delivery) carries a part of the grant of the connection with this epoch.
grantPartOf :: ConnId -> Epoch -> Maybe ByteString -> Bool
grantPartOf connId grantEpoch = \case
  Just s
    | Right (A_MSG body) <- smpDecode s,
      Right (DMLease LMGrant {connId = leased, epoch = e}) <- smpDecode body ->
        leased == connId && e == grantEpoch
  _ -> False

-- | The second part of a forced takeover, in its own thread (once for a connection).
startForce :: AgentClient -> UserId -> ConnId -> Epoch -> AM ()
startForce c userId connId e =
  whenM (atomically $ stateTVar (leaseForcing c) $ \s -> (not $ S.member connId s, S.insert connId s)) $
    void . lift . forkIO $ (void . tryAllErrors' $ finishForce c userId connId e) `E.finally` atomically (modifyTVar' (leaseForcing c) $ S.delete connId)

finishForce :: AgentClient -> UserId -> ConnId -> Epoch -> AM ()
finishForce c userId connId e = do
  -- every device of the user, the forgotten ones too (they may still run and hold the connection)
  -- the devices that confirmed this one, read before the notices are sent: only they process the notice
  confirmed <- withStore' c (`getUserDeviceConnsConfirmed` userId)
  deviceConnIds <- withStore' c (`getUserDeviceConns` userId)
  taken <- notifyForced deviceConnIds >>= maybe (pure False) (\sent -> finish $ filter (`elem` sent) confirmed)
  when taken $ do
    -- with a temporary error the queues are subscribed later. The agreement of the keys started in take_.
    void $ tryAllErrors $ subscribeConnection' c connId
    -- after the agreement of the keys started: the client waits for it before it sends
    atomically $ writeTQueue (leaseQ c) ("", connId, AEvt SAEConn $ LEASE True)
  where
    -- The notices of the takeover to these devices. Returns the devices whose notice is in the queue of its
    -- connection, when these notices aged; Nothing when this is not the takeover of the connection any more.
    -- A notice counts only when its router accepted it, or refused it with AUTH while this device has a sign that the
    -- device is gone (forgotten or removed by the user, or the connection to the device was deleted here; E9vf4,
    -- authNoticeWaits in runSmpQueueMsgDelivery). An AUTH without that sign keeps the delivery, and so this wait: a
    -- router that lost its store answers AUTH while the device lives. A gone sign that comes later (the user forgets
    -- the device) ends it: forgetDeviceConnection makes the delivery try again, and the delivery ends then. The time
    -- that a notice waited on this device does not count, however long (E8, F5, condition 4: not delivered is not
    -- aged; E9f3): the delivery does not give a notice up (leaseNotice in runSmpQueueMsgDelivery), so the takeover
    -- waits here while the queue of a device is full or its router cannot be reached. Before E9f3 a notice that failed after
    -- quotaExceededTimeout (7 days) or messageTimeout (2 days) counted as accepted, and so did a notice that could
    -- not be put into the queue of its connection: the device could come back, find no notice and go on holding.
    notifyForced deviceConnIds = do
      sent <- fmap catMaybes . forM deviceConnIds $ \deviceConnId -> do
        -- The notice of this takeover that waits in the queue already (the agent was started again): not a second
        -- one, a takeover that waits for a device for long would fill its queue with them. Only a notice that was
        -- put into the queue after the device confirmed this one (getSndPendingNotice; E8, F11, Q3): the router can
        -- have accepted a notice whose delivery is still recorded here (the agent stopped before it recorded it),
        -- a device that had not confirmed this one dropped that copy, and the same message sent again is dropped
        -- there as a duplicate. Otherwise a new notice, with a new message: at most one more for a confirmation.
        queued <- withStore' c $ \db -> getSndPendingNotice db deviceConnId forcedMsg
        case queued of
          Just mId -> pure $ Just (deviceConnId, mId)
          Nothing -> giveForced deviceConnId
      ifM (waitAccepted sent []) (Just (map fst sent) <$ unless (null sent) waitAged) (pure Nothing)
    giveForced deviceConnId =
      either (const Nothing) (Just . (deviceConnId,) . fst) <$> tryAllErrors (sendMessage' c deviceConnId PQEncOn SMP.noMsgFlags forcedBody)
    forcedBody = smpEncode $ DMLease $ LMForced connId e
    forcedMsg = A_MSG forcedBody
    -- Waits until no notice waits for its router; False when this is not the takeover of the connection any more.
    -- A delivery that is marked as failed (the store could not read the message) is not accepted and is not tried
    -- again by the delivery (E8, F11, Q5): the notice is given again, once for a device in this wait. When that
    -- fails too the takeover waits (it is started again with the agent).
    waitAccepted notices givenAgain = do
      states <- withStore' c $ \db -> forM notices $ \n@(deviceConnId, mId) -> (n,) <$> sndNoticeState db deviceConnId mId
      let waits = [n | (n, Just False) <- states]
          (toGive, stuck) = partition ((`notElem` givenAgain) . fst) [n | (n, Just True) <- states]
      if null waits && null toGive && null stuck
        then pure True
        else
          ifM
            (forcing <$> withStore' c (`getConnLease` connId))
            ( do
                given <- forM toGive $ \n -> fromMaybe n <$> giveForced (fst n)
                liftIO $ threadDelay 500000
                waitAccepted (waits <> stuck <> given) (givenAgain <> map fst toGive)
            )
            (pure False)
    -- the wait after the routers accepted the notices
    waitAged = do
      FenceConfig {fenceInterval, fenceGrace} <- asks $ leaseFence . config
      -- Delta: a device that holds the connection and did not read its notice cannot confirm its fence after this
      -- (E9vf3) with δ, the longest time from a holder's fence check to its write (fenceSendDeadline, enforced in the
      -- SMP client's send thread): a SEND checked just before the notice aged is written before Delta ends
      let delta = fenceInterval + fenceGrace + fenceClockTolerance + fenceSendDeadline
          waitDelta t0 = do
            liftIO $ threadDelay 500000
            now <- liftIO getFenceTime
            case fenceElapsed t0 now of
              Just d | d >= delta -> pure ()
              Just _ -> waitDelta t0
              -- the clocks disagree (a suspend, the wall clock was set): the wait starts again
              Nothing -> waitDelta now
      -- (not with no notice: there is no device to notify then, and none that a wait would stop)
      liftIO getFenceTime >>= waitDelta
    -- not when the connection came with a grant in the meantime, a newer takeover was seen, or this device left
    forcing ConnLease {holds, epoch, fe} = not holds && epoch == e && fe == e
    -- The takeover ends only when the notice of every device that this device knows aged (E8, F6; E9m):
    -- - a device that became a device of the user during the wait gets the notice too, and the wait starts again
    --   for it. A device gets it (again) when it confirmed this device: before that it drops the notice, and a
    --   notice that was sent to it then does not count (E8, F7, gap A; `notified` has only the devices that had
    --   confirmed this one when their notice was sent);
    -- - not while a connection that was prepared for a device (prepareDeviceConnection: the invitation for a device
    --   that the user adds, which this device knows of but cannot notify) is neither confirmed on both devices nor
    --   deleted or forgotten: that device could get the connection from the device that had it, which may not have
    --   read its notice;
    -- - not while the fence is closed: a message of a device waits to be read by the agent, or the session of a queue
    --   of a device is not confirmed;
    -- - not while the client did not acknowledge a message of a device (it can say that a device was added, or that
    --   this device was removed). The fence does not cover that: a message of a device is acknowledged to the router
    --   when it is stored, and the client processes it later. Checked after the fence: what the agent read while
    --   the fence was checked is in the store by then;
    -- - not while the client waits for the list of the devices from its main device (setUserDevicesListWait; E9m,
    --   E8 F19): a message of a device that was lost here can have said that a device was added, and the client does
    --   not know that device yet. The F8 hold above covers a message that the client has; this one a message that
    --   nobody has. It does not close the fence.
    -- Until then the takeover waits, with a check every second, as long as it is the takeover of the connection (and
    -- is started again when the agent starts, resumeLeaseGrants): the connection is not held and the client gets no
    -- event; it gets LEASE True when the takeover ends.
    finish notified = do
      confirmed <- withStore' c (`getUserDeviceConnsConfirmed` userId)
      case filter (`notElem` notified) confirmed of
        [] ->
          ifM
            (withStore' c (`userDevicesPending` userId))
            again
            $ ifM
              (lift $ leaseFenceOpen c fenceSend connId)
              (ifM ((||) <$> withStore' c deviceMsgsUnacked <*> liftIO (userDevicesListWait c userId)) again (take_ >>= maybe again pure))
              again
        added ->
          notifyForced added >>= \case
            Nothing -> pure False
            -- no notice could be put into the queue of its connection: they are given again
            Just [] -> again
            Just sent -> finish (notified <> sent)
      where
        again =
          ifM
            (forcing <$> withStore' c (`getConnLease` connId))
            (liftIO (threadDelay 1000000) >> finish notified)
            (pure False)
    -- a message of a device of the user that the client did not acknowledge
    deviceMsgsUnacked db = getUserDeviceConns db userId >>= fmap (any (not . null)) . mapM (getUnackedRcvMsgIds db)
    -- Nothing: a connection for a device was prepared, or a message of a device came, in the meantime.
    -- E9vf2 (E9v finding 2; Lease.tla SendRK, where Subscribe and RK are one step from the stored state needsync):
    -- this device holds the connection and starts to agree new keys with the peer in one transaction, as
    -- synchronizeRatchet' does with force: the ratchet key message waits for its delivery, and the ratchet is
    -- RSStarted. Before, the agreement was started after this transaction, under another lock. An agent that stopped
    -- in between held the connection without a ratchet and with RSOk for good: no takeover was left to finish
    -- (getUnfinishedForces), nothing started the agreement, and every send failed. A request that came in between
    -- was granted with a snapshot without a ratchet. Now a restart finds the ratchet key in the delivery queue
    -- (resumeAllDelivery) and the connection held (the client asks with connectionLeases), and grantConnection
    -- refuses the connection while it is not RSOk, while the ratchet key waits to be delivered, and without a ratchet.
    take_ = do
      AgentConfig {e2eEncryptVRange, smpAgentVRange, leaseForceStopAfterTake} <- asks config
      g <- asks random
      (pks, e2eParams) <- liftIO $ CR.generateRcvE2EParams @'C.X448 g (maxVersion e2eEncryptVRange) PQSupportOn
      withConnLock c connId "takeConnectionForced" $ do
        r <- withStore c $ \db -> runExceptT $ do
          lease <- liftIO $ getConnLease db connId
          listWait <- liftIO $ userDevicesListWait c userId
          stillPending <- liftIO $ (listWait ||) <$> ((||) <$> userDevicesPending db userId <*> deviceMsgsUnacked db)
          if not (forcing lease)
            then pure $ Just Nothing
            else
              if stillPending
                then pure Nothing
                else do
                  -- Everything that can fail is read before the first write (withStore does not roll back on Left).
                  rk_ :: Maybe (ConnData, NonEmpty SndQueue, InternalId) <-
                    ExceptT (getConn db connId) >>= \case
                      SomeConn _ (DuplexConnection cData@ConnData {pqSupport} _ sqs) -> do
                        msgId <- storeRatchetKey db (L.head sqs) (maxVersion smpAgentVRange) e2eParams Nothing
                        liftIO $ do
                          when (pqSupport /= PQSupportOn) $ setConnPQSupport db connId PQSupportOn
                          setConnRatchetSync db connId RSStarted
                          setRatchetX3dhKeys db connId pks
                        pure $ Just (cData {pqSupport = PQSupportOn} :: ConnData, sqs, msgId)
                      -- not a duplex connection: there are no keys to agree (synchronizeRatchet' refuses it)
                      _ -> pure Nothing
                  liftIO $ do
                    setConnLease db connId (lease {holds = True} :: ConnLease)
                    createLeaseLog db connId LLForced e
                  pure $ Just $ Just rk_
        case r of
          Nothing -> pure Nothing
          Just Nothing -> pure $ Just False
          Just (Just rk_)
            -- tests: as if the agent stopped right after the transaction
            | leaseForceStopAfterTake -> pure $ Just False
            | otherwise -> do
                forM_ rk_ $ \(cData, sqs, msgId) -> lift $ enqueueRatchetKeyMsgs c cData sqs msgId
                pure $ Just True

abandonConnections' :: AgentClient -> UserId -> [ConnId] -> AM [ConnId]
abandonConnections' c userId connIds = do
  withStore' c $ \db -> setUserLeft db userId True
  forcing <- map fst . filter ((== userId) . snd) <$> withStore' c getUnfinishedForces
  -- One transaction under the locks of all these connections, and what follows it cannot fail: the removal of this
  -- device (LMRemoved) is processed again when its processing failed (E8, F19, (1a)), and a second run finds nothing
  -- to stop, so the first run stops all or nothing. Before, a connection whose step failed was skipped and stayed
  -- held, and the removal was acknowledged.
  (stopped, cancelled) <- ExceptT . withConnLocks c (S.fromList $ connIds <> forcing) "abandonConnections" . runExceptT $ do
    r@(stops, _) <- withStore' c $ \db -> do
      stops <- fmap catMaybes . forM connIds $ \connId -> do
        lease@ConnLease {holds, epoch} <- getConnLease db connId
        isDevice <- isJust <$> getDeviceConn db connId
        if holds && not isDevice
          then do
            setConnLease db connId (lease {holds = False} :: ConnLease)
            dropConnRatchet db connId
            createLeaseLog db connId LLAbandoned epoch
            Just . (connId,) . heldRcvQueues <$> getConn db connId
          else pure Nothing
      -- a takeover ends only while the forced epoch is the epoch (finishForce)
      cancels <- fmap catMaybes . forM forcing $ \connId -> do
        lease@ConnLease {holds, epoch, fe} <- getConnLease db connId
        if not holds && epoch == fe
          then do
            setConnLease db connId (lease {fe = noEpoch} :: ConnLease)
            createLeaseLog db connId LLAbandoned epoch
            pure $ Just (connId, epoch)
          else pure Nothing
      pure (stops, cancels)
    atomically $ forM_ stops $ uncurry (stopHoldingQueues c)
    pure r
  let held = map fst stopped
  -- The notices of the cancelled takeovers that no router accepted yet are deleted (E8, F11, Q4): they do not
  -- expire (E9f3), and one that came to a device late would stop a device that took the connection later with an
  -- epoch that is lower in its own count; the connection would have no holder. It is safe: this device never held
  -- by these takeovers, so their notices protect nobody. A notice that is being sent at this moment is not tried
  -- again (retrySndMsg); a device that got one already is as after a takeover of a device that was lost.
  unless (null cancelled) $ do
    deviceConnIds <- withStore' c (`getUserDeviceConns` userId)
    forM_ deviceConnIds $ \deviceConnId -> void . tryAllErrors . withStore' c $ \db ->
      getConn db deviceConnId >>= \case
        Right (SomeConn _ (DuplexConnection _ _ sqs)) ->
          forM_ cancelled $ \(connId, epoch) -> do
            mIds <- getUndeliveredMsgIdsWith db deviceConnId $ A_MSG $ smpEncode $ DMLease $ LMForced connId epoch
            forM_ mIds $ \mId -> forM_ sqs $ \sq -> deleteSndMsgDelivery db deviceConnId sq (InternalId mId) False
        _ -> pure ()
  pure $ held <> map fst cancelled

-- | The receive queues that a device subscribes while it holds the connection, read in the transaction that stops
-- holding it: what is left after it (stopHoldingQueues) cannot fail, so the step is done in full or not at all and a
-- lease message that is processed again finds it done (E8, F19, (1a)).
heldRcvQueues :: Either StoreError SomeConn -> [RcvQueue]
heldRcvQueues = \case
  Right (SomeConn _ (DuplexConnection _ rqs _)) -> L.toList rqs
  Right (SomeConn _ (RcvConnection _ rq)) -> [rq]
  _ -> []

-- | The queues of a connection that this device does not hold any more are not subscribed by it again.
stopHoldingQueues :: AgentClient -> ConnId -> [RcvQueue] -> STM ()
stopHoldingQueues c connId rqs = do
  unless (null rqs) $ removeSubscriptions c [connId] rqs
  writeTQueue (leaseQ c) ("", connId, AEvt SAEConn $ LEASE False)

-- | A notice of a forced takeover from another device (R-TAKEOVER): the epoch and the chain are moved on, and a
-- holder of an older forced chain stops holding (its ratchet is dropped: the device that forced agrees new keys).
-- The notice came by this device connection (under its lock): a dirty connection is reported to the devices of the user
-- (R-REPORT, E9vf3b).
processForcedNotice :: AgentClient -> UserId -> ConnId -> ConnId -> Epoch -> AM ()
processForcedNotice c userId deviceConnId connId e = do
  cfg <- asks config
  -- the lease and the queues to stop are one transaction, and stopping the subscriptions cannot fail (E8, F19, (1a))
  withConnLock c connId "forcedNotice" $ do
    (stopped_, report_) <- withStore' c $ \db -> do
      conn_ <- getConn db connId
      if isRight conn_
        then do
          lease@ConnLease {holds, epoch, fe, fs} <- getConnLease db connId
          let stops = holds && e > fe
              -- E9vf1 (E8, F28, mode "fix"): a notice of a newer chain (e > fs) sets the epoch to the start of that
              -- chain, also when it is below the epoch here. Each device takes its epochs from its own view (n + 1 of
              -- the epoch it knows), so the counter of an older chain can be above the counter of the chain that
              -- forced it away: with the maximum the grants of the newer chain were refused here, and after a
              -- forced takeover no device could get the connection. A notice of this chain or an older one keeps the
              -- maximum, as before. The epoch here stays at or above fs (also after a grant: its epoch is above its
              -- chain), so a takeover or a grant of this device (n + 1) is still above every notice that it read.
              epoch' = if e > fs then e else max epoch e
          when (e > epoch || e > fs || stops) $ do
            setConnLease db connId (lease {holds = holds && not stops, epoch = epoch', fs = max fs e} :: ConnLease)
            when stops $ do
              dropConnRatchet db connId
              createLeaseLog db connId LLForcedAway e
          -- R-REPORT (E9vf3b; E8, task 322, 4): a takeover that is not of an older chain (e > fe), also when this
          -- device does not hold the connection any more (it gave it away after a SEND that may still land, and that
          -- copy can come after the forcer's new keys). The report is put into the queues of all confirmed device
          -- connections of the user (E8, comment 944), in this transaction and with the end of the mark, before the
          -- notice is acknowledged: a crash neither loses it nor sends it twice. Not only to the device that the notice
          -- came by: a notice that another device relays (deviceLeaseState) can come before the forcer's own, and the
          -- mark is gone then; and the forcer may have given the connection on in its chain. Only a device with fe = e
          -- keeps it (processLeaseReport). A device that is not dirty sends nothing.
          report_ <-
            if e > fe
              then ifM (getConnSendDirty db connId) (queueLeaseReports cfg db userId deviceConnId connId e) (pure [])
              else pure []
          pure (if stops then Just (heldRcvQueues conn_) else Nothing, report_)
        else do
          -- A device that does not have the connection yet (it gets its connections with grants) records the notice
          -- too: a grant of the older chain that was on its way to it when the takeover ended is refused then
          -- (acceptGrant). It has nothing to stop. The notice is kept for the user of the device that sent it, apart
          -- from the leases of the connections (E8, F9): no lease says "not held" for a connection that is not there.
          setLeaseNotice db userId connId e
          pure (Nothing, [])
    forM_ stopped_ $ atomically . stopHoldingQueues c connId
    -- the report is in the store: a failure here leaves it to the delivery when the agent starts again
    forM_ report_ $ \r -> lift (submitSentMsg c r) >>= mapM_ (mapM_ (lift . enqueueSavedMessageB c . Identity) . snd)

-- | Stores the report of the dirty connection (LMReport) for the delivery to every confirmed device connection of the
-- user and to the one that the notice came by, and clears the mark when at least one is stored, in the transaction of
-- the caller (processForcedNotice). Only the lock of the device connection that the notice came by is held: the
-- message IDs, the hash chain and the ratchet of each device connection are read and written in this transaction, so
-- it is atomic with other sends, as a lease message sent by the client. When none can be stored (no duplex device
-- connection with agreed keys, or the store refused it), the mark stays and the next notice of a newer chain tries again.
queueLeaseReports :: AgentConfig -> DB.Connection -> UserId -> ConnId -> ConnId -> Epoch -> IO [((Either AgentErrorType (ConnData, NonEmpty SndQueue), Maybe PQEncryption, MsgFlags, ValueOrRef AMessage), InternalId, PQEncryption)]
queueLeaseReports cfg db userId fromConnId connId e = do
  confirmed <- getUserDeviceConnsConfirmed db userId
  stored <- fmap catMaybes . forM (S.toList $ S.fromList $ fromConnId : confirmed) $ \deviceConnId ->
    getConn db deviceConnId >>= \case
      Right (SomeConn _ (DuplexConnection cData _ sqs)) | not (ratchetSyncSendProhibited cData) -> do
        let req = Right (Right (cData, sqs), Nothing, SMP.noMsgFlags, VRValue Nothing (A_MSG $ smpEncode $ DMLease $ LMReport connId e))
        (_, r) <- storeSentMsg db cfg IM.empty req
        case r of
          Right sent -> pure $ Just sent
          Left err -> Nothing <$ logError ("lease: the report of a dirty connection was not stored: " <> tshow err)
      _ -> pure Nothing
  unless (null stored) $ setConnSendDirty db connId False
  pure stored

-- | The messages from other devices that the client did not acknowledge: the agent acknowledged them to the router
-- when it stored them (processSMP), so the router does not deliver them again. In order, before the queues are
-- subscribed (a message that the router has comes after these). The client processed some of them already, when it
-- stopped before its acknowledgement: as with a message that the router delivers again.
redeliverDeviceMsgs :: AgentClient -> AM ()
redeliverDeviceMsgs c = do
  deviceConnIds <- withStore' c getDeviceConnIds
  forM_ deviceConnIds $ \connId -> void . tryAllErrors . withConnLock c connId "redeliverDeviceMsgs" $ do
    msgIds <- withStore' c (`getUnackedRcvMsgIds` connId)
    forM_ msgIds $ \msgId -> void . tryAllErrors $ do
      RcvMsg {msgMeta, msgBody} <- withStore c $ \db -> getRcvMsg db connId (InternalId msgId)
      case parse smpP (AGENT $ A_MESSAGE "redeliver device msg") msgBody of
        Right (AgentMessage _ (A_MSG body)) ->
          deviceMsgBody c connId body >>= \case
            Right body' -> atomically $ writeTBQueue (subQ c) ("", connId, AEvt SAEConn $ MSG msgMeta {redelivered = True} SMP.noMsgFlags body')
            -- a lease message is processed before it is acknowledged: it is not stored unacknowledged
            Left _ -> pure ()
        _ -> pure ()

resumeLeaseGrants' :: AgentClient -> AM ()
resumeLeaseGrants' c = do
  -- forced takeovers that did not end before the agent stopped
  forces <- withStore' c getUnfinishedForces
  forM_ forces $ \(connId, userId) -> do
    ConnLease {epoch} <- withStore' c (`getConnLease` connId)
    startForce c userId connId epoch
  deviceConnIds <- withStore' c getDeviceConnIds
  forM_ deviceConnIds $ \deviceConnId ->
    withConnLock c deviceConnId "resumeLeaseGrants" $
      withStore c (`getConn` deviceConnId) >>= \(SomeConn _ conn) -> sendLeaseGrants c conn

-- As a grant for a request: under the lock of the connection to the device, the lock of each connection inside it.
-- Only to a device that the user confirmed, and only the connections of its user.
releaseConnections' :: AgentClient -> ConnId -> [ConnId] -> AM [ConnId]
releaseConnections' c deviceConnId connIds0 = do
  -- E9vf11: the full fence before the locks (leaseGrantFenceOpen; grantConnection checks its window under them)
  connIds <- lift $ filterM (leaseGrantFenceOpen c) (filter (/= deviceConnId) connIds0)
  withConnLock c deviceConnId "releaseConnections" $
    withStore c (`getConn` deviceConnId) >>= \(SomeConn _ deviceConn) -> do
      let ConnData {userId} = toConnData deviceConn
      confirmed <- maybe False (> 0) <$> withStore' c (`getDeviceConn` deviceConnId)
      if not confirmed
        then pure []
        else do
          -- not the connection to the device itself: its lock is taken here
          granted <- fmap catMaybes . forM (filter (/= deviceConnId) connIds) $ \connId -> do
            sameUser <- either (const False) (\(SomeConn _ conn) -> (\ConnData {userId = u} -> u == userId) (toConnData conn)) <$> withStore' c (`getConn` connId)
            r <- if sameUser then lift (tryAllErrors' $ grantConnection c deviceConnId connId) else pure (Right False)
            pure $ case r of
              Right True -> Just connId
              _ -> Nothing
          unless (null granted) $ sendLeaseGrants c deviceConn
          pure granted

-- | Processes a lease message from another device of the user, under the lock of the connection to this device.
-- The lock of the leased connection is taken inside this lock, never the other way.
processLeaseMsg :: AgentClient -> Connection c -> LeaseMsg -> AM ()
processLeaseMsg c deviceConn leaseMsg =
  -- A request of this device that is kept for a connection that is not here yet (keepLeaseRequest) is the last
  -- message that was read from it, or it is dropped: any other lease message of the device after it drops it, as
  -- if the request was never sent (E8, F13: the model reads the messages of a device in their order, and a kept
  -- request is a request that is read later). Under the lock of the device connection, as the request is kept.
  -- The same for a request of the device that this device tries to answer (retryGrant, E9q2b): without this, a
  -- device that got the connection from the device that asked gave it back to it after it sent.
  -- Only a message about the same connection, or about the whole user, drops them (E8, F26): the leases are one
  -- instance for each connection, and the order of the messages of a device holds for each one. A device that was
  -- asked for one connection and got another one from the device that asked still answers the request.
  -- the test knob (E9vf12, leaseTestHoldLease)
  testHold >>
  atomically (modifyTVar' (leaseReqs c) (M.filterWithKey $ \(_, k) (d, _) -> requestStays k d) >> modifyTVar' (leaseAsked c) (M.filterWithKey $ \k (d, _) -> requestStays k d)) >>
  -- the confirmation of this device by the other one is recorded also before the user confirmed the other one here
  -- It does not say that the other device sent its leases again (an older build sends it alone): a message of it
  -- that was lost here is missed until LMStateEnd (E9f3; E8, F19, (i)).
  -- Each step below is one transaction, or gives the same result when it is processed again: a message whose
  -- processing failed is not acknowledged and is processed again (handleNotifyAck; E8, F19, (1a)).
  if leaseMsg == LMConfirmed then withStore' c (`setDevicePeerConfirmed` deviceConnId) else
  -- the lease messages of a device that the user did not confirm are ignored
  whenM (maybe False (> 0) <$> withStore' c (`getDeviceConn` deviceConnId)) $ case leaseMsg of
    LMReq connId ->
      -- a device gets the connections of its user only, and a device that was removed gets none
      -- (not the connection to the device itself: its lock is taken here, and it is never given)
      unlessM ((connId == deviceConnId ||) <$> withStore' c (`deviceConnForgotten` deviceConnId)) $ do
        -- Under the lock of the connection, as the grant that brings it (acceptGrant): the request is either kept
        -- before the grant is accepted, or it finds the connection.
        connUser_ <- withConnLock c connId "leaseRequest" $ connUser connId >>= \case
          Nothing -> Nothing <$ keepLeaseRequest c userId deviceConnId connId
          u -> pure u
        when (connUser_ == Just userId) $ do
          -- A grant to this device that was made when this request was processed before, and was not put into the
          -- delivery queue then (the processing failed after the grant was written), is sent now. A grant that is
          -- queued is not queued again (sendLeaseGrants).
          sendLeaseGrants c deviceConn
          -- the test knob (E9vf11, leaseTestReqsHeld)
          whenM (isJust <$> readTVarIO (leaseTestReqsHeld c)) $
            whenM (withStore' c (`getConnHolds` connId)) $
              atomically $ modifyTVar' (leaseTestReqsHeld c) $ fmap (M.insertWith (+) connId 1)
          -- E9vf11 (E8's check of b49d, fix (c)): the grant is not made here, in the thread that processes the
          -- messages, but by retryGrant, after this request is acknowledged and all that was received from the
          -- devices is processed (the full fence, leaseGrantFenceOpen): a notice of a forced takeover that waits in
          -- msgQ, or that the router delivers after this request on the same queue, is read first.
          retryGrant c deviceConnId connId
    LMGrant {connId, epoch, forcedEpoch, partNo, parts, part} ->
      -- A grant does not replace a connection of another user. And not from a device that this device forgot
      -- (removed, or lost): its conversations are taken by force instead (the chat's takeForgotten), at an epoch above
      -- every notice that this device read, which notifies the other devices as any takeover does. A grant of the
      -- forgotten device can come from a chain whose forced takeover a device did not read (E9f3; E8, F22, Q2 (a)).
      -- The forget is checked in the transaction that accepts (acceptGrant; E8, F23, and the re-check of E9vf10c, 1).
      -- Its notices of forced takeovers are still processed (LMForced below).
      whenM (notOtherUser connId) $
        acceptGrant c userId deviceConnId connId epoch forcedEpoch (fromIntegral partNo) (fromIntegral parts) part
    LMForced {connId, epoch} ->
      -- also from a device that was removed: it may still run and have taken the connection
      -- also for a connection that this device does not have yet (not for a connection of another user)
      whenM (notOtherUser connId) $ processForcedNotice c userId deviceConnId connId epoch
    -- R-REPORT (E9vf3b; E8, task 322, 5): a device that read the notice of the forced takeover with this epoch may have
    -- a SEND of the connection that reaches the router late. Also from a device that was forgotten or removed, as
    -- LMForced. Not for a connection of another user.
    LMReport {connId, epoch} -> whenM (notOtherUser connId) $ processLeaseReport c connId epoch
    -- The device removed this one from the profile (or forgot it): before this message is acknowledged, this device
    -- stops holding all connections of the user and gives none, and its forced takeovers that did not end stop
    -- (abandonConnections). The client then gives away what waits, tells the devices what it left, and leaves.
    LMRemoved -> do
      connIds <- withStore' c (`getUserConnIdsAll` userId)
      abandoned <- abandonConnections' c userId connIds
      atomically $ writeTQueue (leaseQ c) ("", deviceConnId, AEvt SAEConn $ DEV_REMOVED abandoned)
    LMConfirmed -> pure ()
    -- The end of what the device knows of the leases, after the ratchet was agreed again: the messages of the device
    -- after the one that was lost here were read in their order before this, so every notice that was lost was sent
    -- again before it (deviceLeaseState; E9f3; E8, F18 and F19, (i)). Only from a device that the user confirmed: the
    -- lease messages of another one are ignored, so its state was not read.
    -- It also ends the quarantine after a restore for this device (R-RESTORE, E9vf10).
    -- Not the wait after the forget of a device (rcv_restored 3, E9vf10c): an LMStateEnd of the device can have been built
    -- before it forgot that device.
    LMStateEnd -> withStore' c $ \db -> setDeviceRcvLost db deviceConnId False >> setDeviceRcvRestoredEnd db deviceConnId
    -- E9vf10c: the answer to the state request with this ID (askDevicesLeaseState) ends that wait; another ID does not
    LMStateDone {askId} -> withStore' c $ \db -> clearDeviceStateAsk db deviceConnId askId
  where
    testHold = do
      d <- atomically $ readTVar (leaseTestHoldLease c) >>= \case
        Just (cId, m, dl) | cId == deviceConnId && m == leaseMsg -> dl <$ writeTVar (leaseTestHoldLease c) Nothing
        _ -> pure 0
      when (d > 0) $ liftIO $ threadDelay d
    connUser connId = either (const Nothing) (\(SomeConn _ conn) -> Just $ (\ConnData {userId = u} -> u) $ toConnData conn) <$> withStore' c (`getConn` connId)
    notOtherUser connId = maybe True (== userId) <$> connUser connId
    -- a request for connection k that came by device connection d; a message that names no connection is about the user
    requestStays k d = d /= deviceConnId || case leaseMsg of
      LMReq _ -> True
      LMGrant {connId} -> k /= connId
      LMForced {connId} -> k /= connId
      LMReport {connId} -> k /= connId
      _ -> False
    ConnData {connId = deviceConnId, userId} = toConnData deviceConn

-- | R-REPORT, the forcer's step (E9vf3b; E8, task 322, 5, as changed in comment 944): a report for the chain of the
-- forced takeover that this device's lease is in (fe = e) is kept (report_pending), in the transaction that processes
-- it, before it is acknowledged. That covers the device that holds the connection in that chain and the forcer whose
-- takeover still waits (it does not hold yet, fe = e): an online device reads the notice within the wait, so its
-- report comes then, and the late copy that it reports can land after the takeover's keys (it is in a proxy, a SOCKS
-- circuit or a suspended socket). Any other report is ignored. The kept report is acted on (leaseReportResync) at
-- once when this device holds with agreed keys, or when the keys of the connection are agreed (leaseReportOnSync).
processLeaseReport :: AgentClient -> ConnId -> Epoch -> AM ()
processLeaseReport c connId e = withConnLock c connId "leaseReport" $ do
  kept <- withStore' c $ \db -> do
    ConnLease {fe} <- getConnLease db connId
    let keep = fe == e && e /= noEpoch
    when keep $ setConnReportPending db connId True
    pure keep
  when kept $ leaseReportResync c connId

-- | The kept report of the connection is acted on when this device holds it and its keys are agreed (RSOk): one more
-- forced agreement of the keys with the peer, as the takeover's (take_ in finishForce), started in one transaction
-- with the end of report_pending and the lease log entry (LLReported), so that a crash neither loses it nor starts it
-- twice (the ratchet key waits for its delivery). Several reports before that make one agreement; a report after it
-- makes another. Under the lock of the connection (the caller has it).
leaseReportResync :: AgentClient -> ConnId -> AM ()
leaseReportResync c connId =
  whenM (withStore' c (`getConnReportPending` connId)) $ do
    AgentConfig {e2eEncryptVRange, smpAgentVRange} <- asks config
    g <- asks random
    (pks, e2eParams) <- liftIO $ CR.generateRcvE2EParams @'C.X448 g (maxVersion e2eEncryptVRange) PQSupportOn
    rk_ <- withStore c $ \db -> runExceptT $ do
      ConnLease {holds, fe} <- liftIO $ getConnLease db connId
      pending <- liftIO $ getConnReportPending db connId
      ExceptT (getConn db connId) >>= \case
        SomeConn _ (DuplexConnection cData@ConnData {pqSupport, ratchetSyncState = RSOk} _ sqs)
          | pending && holds && fe /= noEpoch -> do
              msgId <- storeRatchetKey db (L.head sqs) (maxVersion smpAgentVRange) e2eParams Nothing
              liftIO $ do
                when (pqSupport /= PQSupportOn) $ setConnPQSupport db connId PQSupportOn
                setConnRatchetSync db connId RSStarted
                setRatchetX3dhKeys db connId pks
                setConnReportPending db connId False
                createLeaseLog db connId LLReported fe
              pure $ Just (cData {pqSupport = PQSupportOn} :: ConnData, sqs, msgId)
        _ -> pure Nothing
    forM_ rk_ $ \(cData, sqs, msgId) -> do
      lift $ enqueueRatchetKeyMsgs c cData sqs msgId
      atomically $ modifyTVar' (leaseReportsResynced c) (+ 1)

-- | The keys of the connection were agreed (RSOk), under its lock (processSMP): a kept report is acted on now. A failure
-- leaves the report kept, for the next report or the next agreement.
leaseReportOnSync :: AgentClient -> ConnId -> AM ()
leaseReportOnSync c connId = void $ tryAllErrors $ leaseReportResync c connId

-- | The holder cannot give the connection at this moment (it has a message to send or to acknowledge, or its
-- fence is closed). The other device asks again only after seconds, and a holder that receives all the time
-- (a group, a contact that writes) can be busy every time it is asked. So the holder tries again itself for
-- some seconds, in the short times between its work: one thread for a connection, for the device that asked
-- first. It stops when the connection is given to that device, or after 10 seconds.
-- Also a device that does not have the connection keeps the request for this time: a request reaches all devices
-- once, and a connection that was on its way to this device when the request came was asked for again only by
-- the timer of the other device (seconds for each device that the connection passed). The device gives the
-- connection when it gets it and has sent (leaseWanted).
-- Only a device that asked for the connection itself and waits for it keeps the request: a device that gave the
-- connection and got a second request of the same device after that kept it, and gave the connection away again
-- when it had it the next time, seconds later, to a device that did not want it any more.
-- A device that never had the connection has no record of it and cannot tell whose it is: it keeps such a request
-- apart (keepLeaseRequest), and this starts when the grant brought the connection (acceptGrant).
-- It stops when the device that asked sends another lease message about this connection or the user
-- (processLeaseMsg), as a kept request. When this device gets the connection while it tries, it tries until a
-- second after it stops keeping the connection for itself (leaseWantedFor, grantConnection), not only for 10
-- seconds from the request: the end of the trying and the end of the keeping were both 10 seconds, and the
-- connection was given only when the last try came after the end of the keeping (E9q2b).
retryGrant :: AgentClient -> ConnId -> ConnId -> AM ()
retryGrant c deviceConnId connId = do
  retryStart <- liftIO getCurrentTime
  let retryKey = (deviceConnId, retryStart)
  whenM (atomically $ stateTVar (leaseAsked c) $ \m -> if M.member connId m then (False, m) else (True, M.insert connId retryKey m)) $
    void . lift . forkIO $ do
      let loop :: UTCTime -> AM' ()
          loop retryEnd = do
            liftIO $ threadDelay 100000
            let asked = (== Just retryKey) . M.lookup connId <$> readTVarIO (leaseAsked c)
                held = withStore' c (`getConnHolds` connId)
                notWanted = not . M.member connId <$> readTVarIO (leaseWanted c)
            r <- tryAllErrors' $
              ifM (not <$> asked) (pure True) $
                ifM (not <$> held) notWanted $
                  -- E9vf11: the full fence before the locks, with no device connection excepted
                  -- (leaseGrantFenceOpen: it waits for the acknowledgement of the request and for all that was
                  -- received to be processed); grantConnection checks its window under them. The request and the
                  -- holding are checked again under the lock: a message of the device that asked, processed meanwhile,
                  -- drops the request (processLeaseMsg)
                  ifM (not <$> lift (leaseGrantFenceOpen c connId)) (False <$ logGrantFenceClosed) $
                    withConnLock c deviceConnId "retryGrant" $
                      ifM (not <$> asked) (pure True) $
                        ifM (not <$> held) notWanted $ do
                          granted <- grantConnection c deviceConnId connId
                          when granted $ withStore c (`getConn` deviceConnId) >>= \(SomeConn _ conn) -> sendLeaseGrants c conn
                          pure granted
            case r of
              Right False -> do
                now <- liftIO getCurrentTime
                wanted <- M.lookup connId <$> readTVarIO (leaseWanted c)
                let retryEnd' = case wanted of
                      Just (Just t) -> max retryEnd $ addUTCTime (leaseWantedFor + 1) t
                      _ -> retryEnd
                when (now < retryEnd') $ loop retryEnd'
              _ -> pure ()
          -- as grantConnection records a refusal (a closed fence before the locks is not seen there)
          logGrantFenceClosed :: AM ()
          logGrantFenceClosed = do
            fenceWhy <- readTVarIO (leaseFenceWhy c)
            withStore' c $ \db -> getConnLease db connId >>= \ConnLease {holds, epoch = Epoch n0 _} ->
              when holds $ createLeaseLog db connId (LLRefused $ "fence (" <> fenceWhy <> ")") (Epoch n0 "")
      loop (addUTCTime leaseRequestKept retryStart) `E.finally` atomically (modifyTVar' (leaseAsked c) $ M.update (\r -> if r == retryKey then Nothing else Just r) connId)

-- | A request for a connection that this device has no record of. A device gets its connections with grants, so
-- this is the state of a device that asked for a connection for the first time while its grant is on its way: the
-- device that had the connection gave it away and drops the request, and without this the request was lost here
-- too (the other device got the connection only when it asked again, E9q2).
-- The request is kept in memory for 10 seconds, as a request to a device that has the connection (retryGrant):
-- - only when this device asked for the connection itself and waits for it (leaseWanted), as there;
-- - one for a connection and a user, of the device that asked first;
-- - for the user of the device connection that it came by. Only a grant that is accepted for the same user reads
--   it (acceptGrant), and the connection belongs to that user then. Without a record of the connection its user
--   is not known here, so the request of a device of another user of this agent is kept apart: it does not
--   replace this user's request, and it is never answered with this user's connection.
-- Called under the lock of the connection.
keepLeaseRequest :: AgentClient -> UserId -> ConnId -> ConnId -> AM ()
keepLeaseRequest c userId deviceConnId connId =
  whenM (M.member connId <$> readTVarIO (leaseWanted c)) $ do
    now <- liftIO getCurrentTime
    atomically $ modifyTVar' (leaseReqs c) $ M.alter (Just . keep now) (userId, connId)
  where
    keep now = \case
      Just r@(_, t) | diffUTCTime now t < leaseRequestKept -> r
      _ -> (deviceConnId, now)

-- | The request that was kept for the connection before this device had it, to answer now: the grant that brought
-- the connection was accepted for this user. Not a request that is older than 10 seconds: the device asked again,
-- or gave up. A request of the device that gave the connection is not here: its grant dropped it (processLeaseMsg).
takeLeaseRequest :: AgentClient -> UserId -> ConnId -> UTCTime -> STM (Maybe ConnId)
takeLeaseRequest c userId connId now =
  stateTVar (leaseReqs c) $ \m -> (M.lookup (userId, connId) m >>= fresh, M.delete (userId, connId) m)
  where
    fresh (deviceConnId, t)
      | diffUTCTime now t < leaseRequestKept = Just deviceConnId
      | otherwise = Nothing

leaseRequestKept :: NominalDiffTime
leaseRequestKept = 10

-- | How long a device that asked for a connection and got it keeps it for itself when it does not send.
leaseWantedFor :: NominalDiffTime
leaseWantedFor = 10

-- | Gives the connection to the device that asked for it, when this device holds it and has nothing to deliver.
-- The new epoch, the grant with the snapshot and the loss of the ratchet are one transaction.
grantConnection :: AgentClient -> ConnId -> ConnId -> AM Bool
grantConnection c deviceConnId connId = withConnLock c connId "grantConnection" $ do
  -- R-FENCE: a holder gives a connection away only while the fence is open: under the locks, the window of the full
  -- check that the caller made before it took them (E9vf11, fenceGrant; retryGrant, releaseConnections')
  fenceOpen' <- lift $ leaseFenceOpen c fenceGrant connId
  kept' <- S.member connId <$> readTVarIO (leaseKept c)
  -- A device that asked for the connection and got it has not sent yet: the chat learns of the connection after
  -- the subscription, and the request of another device that waited for the lock of the connection in that time
  -- would take the connection before it was used (three devices passed a connection around and none of them
  -- sent). The request is granted after the device sent, or 10 seconds after it got the connection.
  now <- liftIO getCurrentTime
  wanted <- atomically $ stateTVar (leaseWanted c) $ \m -> case M.lookup connId m of
    Just (Just t) | diffUTCTime now t < leaseWantedFor -> (True, m)
    Just (Just _) -> (False, M.delete connId m)
    _ -> (False, m)
  let kept = kept' || wanted
  withStore' c (`getConn` connId) >>= \case
    Right (SomeConn _ (DuplexConnection ConnData {userId, ratchetSyncState = RSOk} rqs _)) -> do
      g <- asks random
      newDeviceId <- atomically $ C.randomBytes 16 g
      granted <- withStore c $ \db -> runExceptT $ do
        lease@ConnLease {holds, epoch = Epoch n0 _, fe} <- liftIO $ getConnLease db connId
        -- E9vf1: above the grant of this device that is not sent yet, if any. The epoch here can go down to the start
        -- of a newer chain (processForcedNotice), so n + 1 could be the epoch of an older grant of this device whose
        -- parts still wait in the queue: the parts and the store entries of a grant are found by its epoch.
        n <- liftIO $ maybe n0 (\(_, Epoch gn _, _) -> max n0 gn) <$> getLeaseGrant db connId
        hasWork <- liftIO $ connHasWork db connId
        device <- liftIO $ getDeviceConn db connId
        -- not to a device that left or was removed: its connection is being deleted, a grant would not reach it
        targetLive <- liftIO $ (&&) <$> deviceConnLive db deviceConnId <*> (not <$> deviceConnForgotten db deviceConnId)
        -- Lease.tla ProcessG req: rat[d].g # 0. A connection without a ratchet is not given (E9vf2): the device that
        -- gets it could not use it. A device that took it by force has none until the keys are agreed, and an agent
        -- that stopped inside a forced takeover before E9vf2 could be left without one and with RSOk.
        hasRatchet <- liftIO $ connHasRatchet db connId
        if not fenceOpen' || not holds || hasWork || isJust device || kept || not targetLive || not hasRatchet
          then do
            fenceWhy <- liftIO $ readTVarIO (leaseFenceWhy c)
            let why = T.unwords $ ["fence (" <> fenceWhy <> ")" | not fenceOpen'] <> ["work" | hasWork] <> ["device" | isJust device] <> ["kept" | kept'] <> ["wanted" | wanted] <> ["gone" | not targetLive] <> ["no ratchet" | not hasRatchet]
            when holds $ liftIO $ createLeaseLog db connId (LLRefused why) (Epoch n0 "")
            pure False
          else do
            snapshot <- ExceptT $ exportConnSnapshot db connId
            liftIO $ do
              deviceId <- getOrCreateDeviceId db userId newDeviceId
              let epoch' = Epoch (n + 1) deviceId
              setConnLease db connId (lease {holds = False, epoch = epoch'} :: ConnLease)
              setConnGrantedTo db connId deviceConnId
              dropConnRatchet db connId
              createLeaseGrant db LeaseGrant {connId, toConnId = deviceConnId, epoch = epoch', fe, snapshot = smpEncode snapshot}
              createLeaseLog db connId LLGranted epoch'
            pure True
      when granted $ do
        -- For withdrawGrant: the parts of this grant are put into the queue of the device connection after this,
        -- by the thread that has the lock of the device connection (sendLeaseGrants), so each has a later number.
        (ConnLease {epoch = granted'}, lastId) <- withStore' c $ \db -> (,) <$> getConnLease db connId <*> getLastInternalId db deviceConnId
        atomically $ modifyTVar' (leaseGrantsOwn c) $ M.insert connId (deviceConnId, granted', lastId)
        atomically $ removeSubscriptions c [connId] (L.toList rqs)
        atomically $ writeTQueue (leaseQ c) ("", connId, AEvt SAEConn $ LEASE False)
      pure granted
    _ -> pure False

-- | Puts the parts of the grants to this device into its delivery queue.
-- A grant can still be sent more than once (the agent stopped after it put the parts into the queue and before it
-- recorded that, or the router got a part and the agent stopped before it knew): the receiver accepts an epoch once.
sendLeaseGrants :: AgentClient -> Connection c -> AM ()
sendLeaseGrants c = \case
  DuplexConnection cData@ConnData {connId = deviceConnId} _ sqs -> do
    grants <- withStore' c (`getLeaseGrants` deviceConnId)
    forM_ grants $ \LeaseGrant {connId, epoch, fe, snapshot} -> do
      let ps = splitParts snapshot
          parts = fromIntegral $ length ps
      -- A grant stays in the store until its last part is sent (see the SENT of the delivery): when the device
      -- connection is deleted before that, the device did not get the grant and this device takes the connection
      -- back (reclaimGrants). A grant that is in the delivery queue is not put there again.
      -- The grant, not the connection: the device can give the connection back and get it again before the
      -- delivery of the first grant is recorded as sent here.
      queued <- (\m -> (connId, epoch) `elem` [g | ((d, _), g) <- M.toList m, d == deviceConnId]) <$> readTVarIO (leaseGrantMsgs c)
      -- leaseGrantMsgs is empty when the agent starts, so the store says where the parts are (E9g2): the message
      -- with the last part is recorded in the grant when the parts are in the queue. Before that an agent that
      -- started while the other device was offline put all parts into the queue again, at every start.
      unless queued $ withStore' c (\db -> getLeaseGrantState db connId epoch) >>= \case
        LGUnsent -> do
          -- the delivery of the last part can end before its message is recorded here: it waits (leaseGrantsQueuing)
          atomically $ modifyTVar' (leaseGrantsQueuing c) (+ 1)
          (`allFinally` atomically queued') $ do
            mIds <- forM (zip [0 ..] ps) $ \(partNo, part) ->
              fst <$> enqueueMessages c cData sqs SMP.noMsgFlags (A_MSG $ smpEncode $ DMLease LMGrant {connId, epoch, forcedEpoch = fe, partNo, parts, part})
            case reverse mIds of
              mId : _ -> do
                sent <- atomically $ do
                  sent <- S.member (deviceConnId, mId) <$> readTVar (leaseSentMsgs c)
                  unless sent $ modifyTVar' (leaseGrantMsgs c) $ M.insert (deviceConnId, mId) (connId, epoch)
                  pure sent
                -- when the grant was deleted in the meantime (its last part was sent) nothing is recorded
                withStore' c $ \db -> if sent then deleteLeaseGrant db connId epoch else setLeaseGrantMsg db connId epoch mId
              [] -> withStore' c $ \db -> deleteLeaseGrant db connId epoch
        -- the parts wait in the queue since before the agent started: they are not put there again
        LGQueued mId -> do
          atomically $ modifyTVar' (leaseGrantMsgs c) $ M.insert (deviceConnId, mId) (connId, epoch)
          -- The delivery can send the part and delete the grant between the read of the state and this entry (it
          -- removes the entry first, then the grant, then the delivery): the entry would stay.
          withStore' c (\db -> getLeaseGrantState db connId epoch) >>= \case
            LGQueued _ -> pure ()
            _ -> atomically $ modifyTVar' (leaseGrantMsgs c) $ M.delete (deviceConnId, mId)
        -- the last part was sent and the agent stopped before it deleted the grant
        LGSent -> withStore' c $ \db -> deleteLeaseGrant db connId epoch
        LGGone -> pure ()
  _ -> pure ()
  where
    queued' = do
      n <- stateTVar (leaseGrantsQueuing c) $ \n -> (n - 1, n - 1)
      when (n <= 0) $ writeTVar (leaseSentMsgs c) S.empty
    splitParts s
      | B.length s <= grantPartSize = [s]
      | otherwise = let (p, rest) = B.splitAt grantPartSize s in p : splitParts rest

-- | Keeps the part of a grant; with all its parts, takes the connection if the grant is newer than what this device
-- knows, chain first (E9vf1; E8, F28, mode "fix"): its chain (fe, the forced takeover that it descends from) is newer
-- than the last forced takeover that this device has seen (fs), or it is that chain and the grant is above the epoch
-- that this device knows in it. A grant of an older chain is refused (fe < fs). Then this device holds and subscribes.
-- The epoch is compared within the chain only: epochs are taken from each device's own view, and the counter of
-- an older chain can be above the counters of a newer one.
acceptGrant :: AgentClient -> UserId -> ConnId -> ConnId -> Epoch -> Epoch -> Int -> Int -> ByteString -> AM ()
acceptGrant c userId deviceConnId connId epoch fe partNo parts part = do
  ps <- withStore' c $ \db -> do
    saveGrantPart db deviceConnId connId fe epoch partNo part
    getGrantParts db deviceConnId connId fe epoch
  when (map fst ps == [0 .. parts - 1]) $ do
    accepted <- withConnLock c connId "acceptGrant" $ withStore c $ \db -> runExceptT $ do
      -- also what a notice of a forced takeover said before this device had the connection (for this user only)
      (knownEpoch, fs) <- liftIO $ getLeaseBounds db userId connId
      left <- liftIO $ userLeft db userId
      -- not from a device that this device forgot (see LMGrant), checked here and not before: the forget (and the state
      -- that sendDeviceLeaseState reads after it) commits before this transaction or after it (E8, F23; the re-check
      -- of E9vf10c, 1), so a device that answers a state request after its forget has this grant in it, or drops it
      forgotten <- liftIO $ deviceConnForgotten db deviceConnId
      let newer = fe > fs || (fe == fs && epoch > knownEpoch)
      accepted <- case smpDecode $ B.concat $ map snd ps of
        -- dropped, as it was before it came here (not logged)
        _ | forgotten -> pure False
        Right snapshot@ConnSnapshot {connId = connId'} | connId' == connId && newer && not left -> do
          ExceptT $ importConnSnapshot db userId snapshot
          liftIO $ setConnLease db connId ConnLease {holds = True, epoch, fe, fs = fe}
          -- the lease has all that the notice said now (fs = fe >= the epoch of the notice, a chain start)
          liftIO $ deleteLeaseNotice db userId connId
          liftIO $ createLeaseLog db connId LLAccepted epoch
          pure True
        _ -> False <$ liftIO (createLeaseLog db connId LLRejected epoch)
      liftIO $ deleteGrantParts db deviceConnId connId
      pure accepted
    when accepted $ do
      ts <- liftIO getCurrentTime
      atomically $ modifyTVar' (leaseWanted c) $ M.adjust (const $ Just ts) connId
      -- The request of another device that came before this grant (keepLeaseRequest): this device gives the
      -- connection to it when it has sent, or after 10 seconds (grantConnection), without another request.
      -- After the lock of the connection: a request is kept only under it, while the connection is not here.
      atomically (takeLeaseRequest c userId connId ts) >>= mapM_ (\reqDeviceConnId -> retryGrant c reqDeviceConnId connId)
    -- subscribing waits for the router: not in the thread that processes the messages from the routers
    -- (the fence can be closed until the grant is acknowledged: the queues are subscribed later then)
    when accepted . void . lift . forkIO $ subscribeIfHeld c connId "acceptGrant"
#endif

-- | Diagnostic: why the fence keeps the connection from receiving or sending, in the lease log (a reason that is
-- the last entry already is not written again). The reason is the last one that the fence found.
logFenceClosed :: AgentClient -> ConnId -> Text -> AM' ()
#if !defined(dbPostgres)
logFenceClosed c connId what = do
  why <- readTVarIO (leaseFenceWhy c)
  void . runExceptT . withStore' c $ \db -> do
    ConnLease {epoch} <- getConnLease db connId
    createLeaseLog db connId (LLRefused $ what <> " fence (" <> why <> ")") epoch
#else
logFenceClosed _ _ _ = pure ()
#endif

-- | The connection, when this device holds it: commands that change the connection or its queues,
-- or send to the peer, belong to the holder.
getHeldConn :: AgentClient -> ConnId -> String -> AM SomeConn
getHeldConn c connId cmd = do
  held <- withStore' c (`connHeld` connId)
  unless held $ throwE $ CONN NOT_HELD cmd
  withStore c (`getConn` connId)

synchronizeRatchet' :: AgentClient -> ConnId -> PQSupport -> Bool -> AM ConnectionStats
synchronizeRatchet' c connId pqSupport' force = withConnLock c connId "synchronizeRatchet" $ do
  getHeldConn c connId "synchronizeRatchet" >>= \case
    SomeConn _ (DuplexConnection cData@ConnData {pqSupport} rqs sqs)
      | ratchetSyncAllowed cData || force -> do
          -- check queues are not switching?
          let cData' = cData {pqSupport = pqSupport'} :: ConnData
          AgentConfig {e2eEncryptVRange, smpAgentVRange} <- asks config
          g <- asks random
          (pks, e2eParams) <- liftIO $ CR.generateRcvE2EParams g (maxVersion e2eEncryptVRange) pqSupport'
          msgId <- withStore c $ \db -> runExceptT $ do
            msgId <- storeRatchetKey db (L.head sqs) (maxVersion smpAgentVRange) e2eParams Nothing
            liftIO $ do
              when (pqSupport' /= pqSupport) $ setConnPQSupport db connId pqSupport'
              setConnRatchetSync db connId RSStarted
              setRatchetX3dhKeys db connId pks
            pure msgId
          lift $ enqueueRatchetKeyMsgs c cData' sqs msgId
          let cData'' = cData' {ratchetSyncState = RSStarted} :: ConnData
              conn' = DuplexConnection cData'' rqs sqs
          connectionStats c conn'
      | otherwise -> throwE $ CMD PROHIBITED "synchronizeRatchet: not allowed"
    _ -> throwE $ CMD PROHIBITED "synchronizeRatchet: not duplex"

ackQueueMessage :: AgentClient -> RcvQueue -> SMP.MsgId -> AM (Maybe ATransmission)
ackQueueMessage c rq@RcvQueue {userId, connId, server, rcvId, rcvSwchStatus} srvMsgId = do
  incSMPServerStat c userId server ackAttempts
  sentAt <- liftIO getFenceTime
  tryAllErrors (sendAck c rq srvMsgId) >>= \case
    Right drained -> do
      -- the router answered OK: the queue was empty (R-FENCE, deviceEmptyAt), only for the queues of the devices
      when drained $ liftIO getFenceTime >>= \answeredAt -> atomically $ whenM (TM.member (server, rcvId) (deviceUnacked c)) $ TM.insert (server, rcvId) (sentAt, answeredAt) (deviceEmptyAt c)
      deviceAcked
      sendMsgNtf ackMsgs (drained && rcvSwchStatus == Just RSReceivedQEND)
    Left (SMP _ SMP.NO_MSG) -> deviceAcked >> sendMsgNtf ackNoMsgErrs False
    Left e -> do
      unless (temporaryOrHostError e) $ incSMPServerStat c userId server ackOtherErrs
      -- the queue of a device is not at its router: the lease fence of the user is closed for good (E9f3b)
      case e of
        SMP _ SMP.AUTH -> withStore' c $ \db -> markDeviceRcvAuth db connId rcvId
        _ -> pure ()
      throwE e
  where
    -- the lease fence: the router answered, the next message from this device, if there is one, is received
    deviceAcked =
      atomically $ whenM (isJust <$> TM.lookupDelete (server, rcvId) (deviceUnacked c)) $ modifyTVar' (deviceAckSeq c) (+ 1)
    sendMsgNtf stat ended = do
      incSMPServerStat c userId server stat
      ifM (liftIO $ hasGetLock c rq)
        (do atomically $ releaseGetLock c rq
            brokerTs_ <- eitherToMaybe <$> tryAllErrors (withStore c $ \db -> getRcvMsgBrokerTs db connId srvMsgId)
            pure $ Just ("", connId, AEvt SAEConn $ MSGNTF srvMsgId brokerTs_))
        (Nothing <$ when ended (deleteRcvQueueAsync c rq))

deleteRcvQueueAsync :: AgentClient -> RcvQueue -> AM ()
deleteRcvQueueAsync c rq@RcvQueue {connId, server, rcvId} = do
  withStore' c (`setRcvQueueDeleted` rq)
  enqueueCommand c "" connId (Just server) $ AInternalCommand $ ICDeleteRcvQueue rcvId

-- | Suspend SMP agent connection (OFF command) in Reader monad
suspendConnection' :: AgentClient -> NetworkRequestMode -> ConnId -> AM ()
suspendConnection' c nm connId = withConnLock c connId "suspendConnection" $ do
  SomeConn _ conn <- withStore c (`getConn` connId)
  case conn of
    DuplexConnection _ rqs _ -> mapM_ (suspendQueue c nm) rqs
    RcvConnection _ rq -> suspendQueue c nm rq
    ContactConnection _ rq -> suspendQueue c nm rq
    SndConnection _ _ -> throwE $ CONN SIMPLEX "suspendConnection"
    NewConnection _ -> throwE $ CMD PROHIBITED "suspendConnection"

-- | Delete SMP agent connection (DEL command) in Reader monad
-- unlike deleteConnectionAsync, this function does not mark connection as deleted in case of deletion failure
-- currently it is used only in tests
deleteConnection' :: AgentClient -> NetworkRequestMode -> ConnId -> AM ()
deleteConnection' c nm connId = toConnResult connId =<< deleteConnections' c nm [connId]
{-# INLINE deleteConnection' #-}

connRcvQueues :: Connection' d rq sq -> [rq]
connRcvQueues = \case
  DuplexConnection _ rqs _ -> L.toList rqs
  RcvConnection _ rq -> [rq]
  ContactConnection _ rq -> [rq]
  SndConnection _ _ -> []
  NewConnection _ -> []

-- Unlike deleteConnectionsAsync, this function does not mark connections as deleted in case of deletion failure.
deleteConnections' :: AgentClient -> NetworkRequestMode -> [ConnId] -> AM (Map ConnId (Either AgentErrorType ()))
deleteConnections' = deleteConnections_ getConns False False
{-# INLINE deleteConnections' #-}

deleteDeletedConns :: AgentClient -> [ConnId] -> AM (Map ConnId (Either AgentErrorType ()))
deleteDeletedConns c = deleteConnections_ getDeletedConns True False c NRMBackground
{-# INLINE deleteDeletedConns #-}

deleteDeletedWaitingDeliveryConns :: AgentClient -> [ConnId] -> AM (Map ConnId (Either AgentErrorType ()))
deleteDeletedWaitingDeliveryConns c = deleteConnections_ getConns True True c NRMBackground
{-# INLINE deleteDeletedWaitingDeliveryConns #-}

prepareDeleteConnections_ ::
  (DB.Connection -> [ConnId] -> IO [Either StoreError SomeConn]) ->
  AgentClient ->
  Bool ->
  [ConnId] ->
  AM (Map ConnId (Either AgentErrorType ()), [RcvQueue], [ConnId])
prepareDeleteConnections_ getConnections c waitDelivery connIds = do
  -- the connection to another device of the user: what was given to it and not sent comes back
  forM_ connIds $ \connId -> void $ tryAllErrors $ reclaimGrants c connId
  conns <- withStore' c (`getConnections` connIds)
  let res@(delRs, rqs, connIds') = foldr partitionResultsConns (M.empty, [], []) $ zip connIds conns
  atomically $ removeSubscriptions c connIds' rqs
  lift $ forM_ (L.nonEmpty connIds') unsubNtfConnIds
  -- ! delRs is not used to notify about the result in any of the calling functions,
  -- ! it is only used to check results count in deleteConnections_;
  -- ! if it was used to notify about the result, it might be necessary to differentiate
  -- ! between completed deletions of connections, and deletions delayed due to wait for delivery (see deleteConn)
  deliveryTimeout <- if waitDelivery then asks (Just . connDeleteDeliveryTimeout . config) else pure Nothing
  cIds_ <- lift $ L.nonEmpty . catMaybes . rights <$> withStoreBatch' c (\db -> map (deleteConn db deliveryTimeout) (M.keys delRs))
  forM_ cIds_ $ \cIds -> notify ("", "", AEvt SAEConn $ DEL_CONNS cIds)
  pure res
  where
    partitionResultsConns ::
      (ConnId, Either StoreError SomeConn) ->
      (Map ConnId (Either AgentErrorType ()), [RcvQueue], [ConnId]) ->
      (Map ConnId (Either AgentErrorType ()), [RcvQueue], [ConnId])
    partitionResultsConns (connId, conn_) (rs, rqs, cIds) = case conn_ of
      Left e -> (M.insert connId (Left $ storeError e) rs, rqs, cIds)
      Right (SomeConn _ conn) -> case connRcvQueues conn of
        [] -> (M.insert connId (Right ()) rs, rqs, cIds)
        rqs' -> (rs, rqs' ++ rqs, connId : cIds)
    unsubNtfConnIds :: NonEmpty ConnId -> AM' ()
    unsubNtfConnIds connIds' = do
      ns <- asks ntfSupervisor
      atomically $ writeTBQueue (ntfSubQ ns) (NSCDeleteSub, connIds')
    notify = atomically . writeTBQueue (subQ c)

deleteConnQueues :: AgentClient -> NetworkRequestMode -> Bool -> Bool -> [RcvQueue] -> AM' (Map ConnId (Either AgentErrorType ()))
deleteConnQueues c nm waitDelivery ntf rqs = do
  -- The queues of a connection that another device of the user has are removed from this device only:
  -- at the routers they belong to the device that has the connection.
  held <- S.fromList . map fst . filter snd . rights <$> withStoreBatch' c (\db -> map (\cId -> (cId,) <$> connHeld db cId) $ S.toList $ S.fromList $ map qConnId rqs)
  let (heldRqs, otherRqs) = partition ((`S.member` held) . qConnId) rqs
  rs <- connResults <$> (deleteQueueRecs . (map (,Right ()) otherRqs <>) =<< deleteQueues c nm heldRqs)
  let connIds = M.keys $ M.filter isRight rs
  deliveryTimeout <- if waitDelivery then asks (Just . connDeleteDeliveryTimeout . config) else pure Nothing
  cIds_ <- L.nonEmpty . catMaybes . rights <$> withStoreBatch' c (\db -> map (deleteConn db deliveryTimeout) connIds)
  forM_ cIds_ $ \cIds -> notify ("", "", AEvt SAEConn $ DEL_CONNS cIds)
  pure rs
  where
    deleteQueueRecs :: [(RcvQueue, Either AgentErrorType ())] -> AM' [(RcvQueue, Either AgentErrorType ())]
    deleteQueueRecs rs = do
      maxErrs <- asks $ deleteErrorCount . config
      rs' <- rights <$> withStoreBatch' c (\db -> map (deleteQueueRec db maxErrs) rs)
      let delQ ((rq, _), err_) = (qConnId rq,qServer rq,queueId rq,) <$> err_
          delQs_ = L.nonEmpty $ mapMaybe delQ rs'
      forM_ delQs_ $ \delQs -> notify ("", "", AEvt SAEConn $ DEL_RCVQS delQs)
      pure $ map fst rs'
      where
        deleteQueueRec ::
          DB.Connection ->
          Int ->
          (RcvQueue, Either AgentErrorType ()) ->
          IO ((RcvQueue, Either AgentErrorType ()), Maybe (Maybe AgentErrorType)) -- Nothing - no event, Just Nothing - no error
        deleteQueueRec db maxErrs (rq@RcvQueue {userId, server}, r) = case r of
          Right _ -> deleteConnRcvQueue db rq $> ((rq, r), Just Nothing)
          Left e
            | temporaryOrHostError e && deleteErrors rq + 1 < maxErrs -> incRcvDeleteErrors db rq $> ((rq, r), Nothing)
            | otherwise -> do
                deleteConnRcvQueue db rq
                -- attempts and successes are counted in deleteQueues function
                incSMPServerStat c userId server connDeleted
                pure ((rq, Right ()), Just (Just e))
    notify = when ntf . atomically . writeTBQueue (subQ c)
    connResults :: [(RcvQueue, Either AgentErrorType ())] -> Map ConnId (Either AgentErrorType ())
    connResults = M.map snd . foldl' addResult M.empty
      where
        -- collects results by connection ID
        addResult :: Map ConnId QCmdResult -> (RcvQueue, Either AgentErrorType ()) -> Map ConnId QCmdResult
        addResult rs (RcvQueue {connId, status}, r) = M.alter (combineRes (status, r)) connId rs
        -- combines two results for one connection, by prioritizing errors in Active queues
        combineRes :: QCmdResult -> Maybe QCmdResult -> Maybe QCmdResult
        combineRes r' (Just r) = Just $ if order r <= order r' then r else r'
        combineRes r' _ = Just r'
        order :: QCmdResult -> Int
        order (Active, Left _) = 1
        order (_, Left _) = 2
        order _ = 3

deleteConnections_ ::
  (DB.Connection -> [ConnId] -> IO [Either StoreError SomeConn]) ->
  Bool ->
  Bool ->
  AgentClient ->
  NetworkRequestMode ->
  [ConnId] ->
  AM (Map ConnId (Either AgentErrorType ()))
deleteConnections_ _ _ _ _ _ [] = pure M.empty
deleteConnections_ getConnections ntf waitDelivery c nm connIds = do
  (rs, rqs, _) <- prepareDeleteConnections_ getConnections c waitDelivery connIds
  rcvRs <- lift $ deleteConnQueues c nm waitDelivery ntf rqs
  let rs' = M.union rs rcvRs
  notifyResultError rs'
  pure rs'
  where
    notifyResultError :: Map ConnId (Either AgentErrorType ()) -> AM ()
    notifyResultError rs = do
      let actual = M.size rs
          expected = length connIds
      when (actual /= expected) . atomically $
        writeTBQueue (subQ c) ("", "", AEvt SAEConn $ ERR $ INTERNAL $ "deleteConnections result size: " <> show actual <> ", expected " <> show expected)

getConnectionServers' :: AgentClient -> ConnId -> AM ConnectionStats
getConnectionServers' c connId = do
  SomeConn _ conn <- withStore c (`getConn` connId)
  connectionStats c conn

getConnectionVerifyCodes' :: AgentClient -> ConnId -> AM ConnVerifyCodes
getConnectionVerifyCodes' c connId =
  getConnectionsVerifyCodes' c [connId] >>= maybe (throwE $ CONN NOT_FOUND "") pure . M.lookup connId

getConnectionsVerifyCodes' :: AgentClient -> [ConnId] -> AM (Map ConnId ConnVerifyCodes)
getConnectionsVerifyCodes' c connIds = withStore' c (`getRatchetVerifyCodes` connIds)

connectionStats :: AgentClient -> Connection c -> AM ConnectionStats
connectionStats c = \case
  RcvConnection cData rq -> do
    rcvQueuesInfo <- (: []) <$> rcvQueueInfo cData rq
    pure (stats cData) {rcvQueuesInfo, subStatus = connSubStatus rcvQueuesInfo}
  SndConnection cData sq -> do
    pure (stats cData) {sndQueuesInfo = [sndQueueInfo sq]}
  DuplexConnection cData rqs sqs -> do
    rcvQueuesInfo <- mapM (rcvQueueInfo cData) (L.toList rqs)
    pure
      (stats cData)
        { rcvQueuesInfo,
          sndQueuesInfo = map sndQueueInfo $ L.toList sqs,
          subStatus = connSubStatus rcvQueuesInfo
        }
  ContactConnection cData rq -> do
    rcvQueuesInfo <- (: []) <$> rcvQueueInfo cData rq
    pure (stats cData) {rcvQueuesInfo, subStatus = connSubStatus rcvQueuesInfo}
  NewConnection cData ->
    pure $ stats cData
  where
    stats :: ConnData -> ConnectionStats
    stats ConnData {connAgentVersion, ratchetSyncState} =
      ConnectionStats
        { connAgentVersion,
          rcvQueuesInfo = [],
          sndQueuesInfo = [],
          ratchetSyncState,
          ratchetSyncSupported = True,
          subStatus = Nothing
        }
    rcvQueueInfo :: ConnData -> RcvQueue -> AM RcvQueueInfo
    rcvQueueInfo cData rq@RcvQueue {server, status, rcvSwchStatus} = do
      subStatus <- atomically checkQueueSubStatus
      pure $ RcvQueueInfo {rcvServer = server, status, rcvSwitchStatus = rcvSwchStatus, canAbortSwitch = canAbortRcvSwitch cData rq, subStatus}
      where
        checkQueueSubStatus :: STM SubscriptionStatus
        checkQueueSubStatus =
          ifM (hasActiveSubscription c rq) (pure SSActive) $
            ifM (hasPendingSubscription c rq) (pure SSPending) $
              maybe SSNoSub (SSRemoved . show) <$> hasRemovedSubscription c rq
    sndQueueInfo :: SndQueue -> SndQueueInfo
    sndQueueInfo SndQueue {server, status, sndSwchStatus} =
      SndQueueInfo {sndServer = server, status, sndSwitchStatus = sndSwchStatus}
    connSubStatus :: [RcvQueueInfo] -> Maybe SubscriptionStatus
    connSubStatus rqs =
      let isActive RcvQueueInfo {status} = status == Active
          subStatus' RcvQueueInfo {subStatus} = subStatus
       in minimum . L.map subStatus' <$> (L.nonEmpty (filter isActive rqs) <|> L.nonEmpty rqs)

-- | Change servers to be used for creating new queues.
-- This function will set all servers as enabled in case all passed servers are disabled.
setProtocolServers :: forall p. (ProtocolTypeI p, UserProtocol p) => AgentClient -> UserId -> NonEmpty (ServerCfg p) -> IO ()
setProtocolServers c userId srvs = do
  checkUserServers "setProtocolServers" srvs
  atomically $ TM.insert userId (mkUserServers srvs) (userServers c)

-- | Change the entitlement credential presented to XFTP servers for the user.
-- The credential is presented in the handshake, so the user's XFTP clients are closed to present the new one.
setUserEntitlement :: AgentClient -> UserId -> Maybe EntitlementCredential -> IO ()
setUserEntitlement c userId cred_ = do
  changed <- atomically $ do
    prev_ <- TM.lookup userId $ userEntitlements c
    if prev_ == cred_
      then pure False
      else True <$ maybe (TM.delete userId) (TM.insert userId) cred_ (userEntitlements c)
  when changed $ closeUserXFTPClients c userId

checkUserServers :: Text -> NonEmpty (ServerCfg p) -> IO ()
checkUserServers name srvs =
  unless (any (\ServerCfg {enabled} -> enabled) srvs) $
    logWarn (name <> ": all passed servers are disabled, using all servers.")

registerNtfToken' :: AgentClient -> NetworkRequestMode -> DeviceToken -> NotificationsMode -> AM NtfTknStatus
registerNtfToken' c nm suppliedDeviceToken suppliedNtfMode =
  withStore' c getSavedNtfToken >>= \case
    Just tkn@NtfToken {deviceToken = savedDeviceToken, ntfTokenId, ntfTknStatus, ntfTknAction, ntfMode = savedNtfMode} -> do
      status <- case (ntfTokenId, ntfTknAction) of
        (Nothing, Just NTARegister) -> do
          when (savedDeviceToken /= suppliedDeviceToken) $ withStore' c $ \db -> updateDeviceToken db tkn suppliedDeviceToken
          registerToken tkn $> NTRegistered
        -- possible improvement: add minimal time before repeat registration
        (Just tknId, Nothing)
          | savedDeviceToken == suppliedDeviceToken ->
              registerToken tkn $> NTRegistered
          | otherwise -> replaceToken tknId
        (Just tknId, Just (NTAVerify code))
          | savedDeviceToken == suppliedDeviceToken ->
              t tkn (NTActive, Just NTACheck) $ agentNtfVerifyToken c nm tknId tkn code
          | otherwise -> replaceToken tknId
        (Just tknId, Just NTACheck)
          | savedDeviceToken == suppliedDeviceToken -> do
              ns <- asks ntfSupervisor
              let tkn' = tkn {ntfMode = suppliedNtfMode}
              atomically $ nsUpdateToken ns tkn'
              agentNtfCheckToken c nm tknId tkn' >>= \case
                NTActive -> do
                  when (suppliedNtfMode == NMInstant) $ initializeNtfSubs c
                  when (suppliedNtfMode == NMPeriodic && savedNtfMode == NMInstant) $ deleteNtfSubs c NSCSmpDelete
                  lift $ setCronInterval c nm tknId tkn
                  t tkn' (NTActive, Just NTACheck) $ pure ()
                status -> t tkn' (status, Nothing) $ pure ()
          | otherwise -> replaceToken tknId
        -- deprecated
        (Just _tknId, Just NTADelete) -> deleteToken c tkn $> NTExpired
        _ -> pure ntfTknStatus
      withStore' c $ \db -> updateNtfMode db tkn suppliedNtfMode
      pure status
      where
        replaceToken :: NtfTokenId -> AM NtfTknStatus
        replaceToken tknId = do
          ns <- asks ntfSupervisor
          tryReplace ns `catchAllErrors` \e ->
            if temporaryOrHostError e
              then throwE e
              else do
                withStore' c $ \db -> removeNtfToken db tkn
                atomically $ nsRemoveNtfToken ns
                createToken
          where
            tryReplace ns = do
              agentNtfReplaceToken c nm tknId tkn suppliedDeviceToken
              withStore' c $ \db -> updateDeviceToken db tkn suppliedDeviceToken
              atomically $ nsUpdateToken ns tkn {deviceToken = suppliedDeviceToken, ntfTknStatus = NTRegistered, ntfMode = suppliedNtfMode}
              pure NTRegistered
    _ -> createToken
  where
    t tkn = withToken c nm tkn Nothing
    createToken :: AM NtfTknStatus
    createToken =
      lift (getNtfServer c) >>= \case
        Just ntfServer ->
          asks (rcvAuthAlg . config) >>= \case
            C.AuthAlg a -> do
              g <- asks random
              tknKeys <- atomically $ C.generateAuthKeyPair a g
              dhKeys <- atomically $ C.generateKeyPair g
              let tkn = newNtfToken suppliedDeviceToken ntfServer tknKeys dhKeys suppliedNtfMode
              withStore' c (`createNtfToken` tkn)
              registerToken tkn
              pure NTRegistered
        _ -> throwE $ CMD PROHIBITED "createToken"
    registerToken :: NtfToken -> AM ()
    registerToken tkn@NtfToken {ntfPubKey, ntfDhKeys = (pubDhKey, privDhKey)} = do
      (tknId, srvPubDhKey) <- agentNtfRegisterToken c nm tkn ntfPubKey pubDhKey
      let dhSecret = C.dh' srvPubDhKey privDhKey
      withStore' c $ \db -> updateNtfTokenRegistration db tkn tknId dhSecret
      ns <- asks ntfSupervisor
      atomically $ nsUpdateToken ns tkn {deviceToken = suppliedDeviceToken, ntfTknStatus = NTRegistered, ntfMode = suppliedNtfMode}

verifyNtfToken' :: AgentClient -> NetworkRequestMode -> DeviceToken -> C.CbNonce -> ByteString -> AM ()
verifyNtfToken' c nm deviceToken nonce code =
  withStore' c getSavedNtfToken >>= \case
    Just tkn@NtfToken {deviceToken = savedDeviceToken, ntfTokenId = Just tknId, ntfDhSecret = Just dhSecret, ntfMode} -> do
      when (deviceToken /= savedDeviceToken) . throwE $ CMD PROHIBITED "verifyNtfToken: different token"
      code' <- liftEither . bimap cryptoError NtfRegCode $ C.cbDecrypt dhSecret nonce code
      toStatus <-
        withToken c nm tkn (Just (NTConfirmed, NTAVerify code')) (NTActive, Just NTACheck) $
          agentNtfVerifyToken c nm tknId tkn code'
      when (toStatus == NTActive) $ do
        lift $ setCronInterval c nm tknId tkn
        when (ntfMode == NMInstant) $ initializeNtfSubs c
    _ -> throwE $ CMD PROHIBITED "verifyNtfToken: no token"

setCronInterval :: AgentClient -> NetworkRequestMode -> NtfTokenId -> NtfToken -> AM' ()
setCronInterval c nm tknId tkn = do
  cron <- asks $ ntfCron . config
  void $ forkIO $ void $ runExceptT $ agentNtfSetCronInterval c nm tknId tkn cron

checkNtfToken' :: AgentClient -> NetworkRequestMode -> DeviceToken -> AM NtfTknStatus
checkNtfToken' c nm deviceToken =
  withStore' c getSavedNtfToken >>= \case
    Just tkn@NtfToken {deviceToken = savedDeviceToken, ntfTokenId = Just tknId, ntfTknAction} -> do
      when (deviceToken /= savedDeviceToken) . throwE $ CMD PROHIBITED "checkNtfToken: different token"
      status <- agentNtfCheckToken c nm tknId tkn
      let action = case status of
            NTInvalid _ -> Nothing
            NTExpired -> Nothing
            _ -> ntfTknAction
      withStore' c $ \db -> updateNtfToken db tkn status action
      pure status
    _ -> throwE $ CMD PROHIBITED "checkNtfToken: no token"

deleteNtfToken' :: AgentClient -> DeviceToken -> AM ()
deleteNtfToken' c deviceToken =
  withStore' c getSavedNtfToken >>= \case
    Just tkn@NtfToken {deviceToken = savedDeviceToken} -> do
      when (deviceToken /= savedDeviceToken) $ logWarn "deleteNtfToken: different token"
      deleteToken c tkn
      deleteNtfSubs c NSCSmpDelete
    _ -> throwE $ CMD PROHIBITED "deleteNtfToken: no token"

getNtfToken' :: AgentClient -> AM (DeviceToken, NtfTknStatus, NotificationsMode, NtfServer)
getNtfToken' c =
  withStore' c getSavedNtfToken >>= \case
    Just NtfToken {deviceToken, ntfTknStatus, ntfMode, ntfServer} -> pure (deviceToken, ntfTknStatus, ntfMode, ntfServer)
    _ -> throwE $ CMD PROHIBITED "getNtfToken"

getNtfTokenData' :: AgentClient -> AM NtfToken
getNtfTokenData' c =
  withStore' c getSavedNtfToken >>= \case
    Just tkn -> pure tkn
    _ -> throwE $ CMD PROHIBITED "getNtfTokenData"

-- | Set connection notifications, in Reader monad
toggleConnectionNtfs' :: AgentClient -> ConnId -> Bool -> AM ()
toggleConnectionNtfs' c connId enable = do
  SomeConn _ conn <- withStore c (`getConn` connId)
  case conn of
    DuplexConnection cData _ _ -> toggle cData
    RcvConnection cData _ -> toggle cData
    ContactConnection cData _ -> toggle cData
    _ -> throwE $ CONN SIMPLEX "toggleConnectionNtfs"
  where
    toggle :: ConnData -> AM ()
    toggle ConnData {enableNtfs}
      | enableNtfs == enable = pure ()
      | otherwise = do
          withStore' c $ \db -> setConnectionNtfs db connId enable
          ns <- asks ntfSupervisor
          let cmd = if enable then NSCCreate else NSCSmpDelete
          liftIO $ sendNtfSubCommand ns (cmd, [connId])

withToken :: AgentClient -> NetworkRequestMode -> NtfToken -> Maybe (NtfTknStatus, NtfTknAction) -> (NtfTknStatus, Maybe NtfTknAction) -> AM a -> AM NtfTknStatus
withToken c nm tkn@NtfToken {deviceToken, ntfMode} from_ (toStatus, toAction_) f = do
  ns <- asks ntfSupervisor
  forM_ from_ $ \(status, action) -> do
    withStore' c $ \db -> updateNtfToken db tkn status (Just action)
    atomically $ nsUpdateToken ns tkn {ntfTknStatus = status, ntfTknAction = Just action}
  tryAllErrors f >>= \case
    Right _ -> do
      withStore' c $ \db -> updateNtfToken db tkn toStatus toAction_
      let updatedToken = tkn {ntfTknStatus = toStatus, ntfTknAction = toAction_}
      atomically $ nsUpdateToken ns updatedToken
      pure toStatus
    Left e@(NTF _ AUTH) -> do
      withStore' c $ \db -> removeNtfToken db tkn
      atomically $ nsRemoveNtfToken ns
      void $ registerNtfToken' c nm deviceToken ntfMode
      throwE e
    Left e -> throwE e

initializeNtfSubs :: AgentClient -> AM ()
initializeNtfSubs c = sendNtfConnCommands c NSCCreate
{-# INLINE initializeNtfSubs #-}

deleteNtfSubs :: AgentClient -> NtfSupervisorCommand -> AM ()
deleteNtfSubs c deleteCmd = do
  ns <- asks ntfSupervisor
  void . atomically . flushTBQueue $ ntfSubQ ns
  sendNtfConnCommands c deleteCmd

sendNtfConnCommands :: AgentClient -> NtfSupervisorCommand -> AM ()
sendNtfConnCommands c cmd = do
  ns <- asks ntfSupervisor
  connIds <- liftIO $ S.toList <$> getSubscriptions c
  rs <- withStore' c (`getConnsData` connIds)
  let (connIds', errs) = enabledNtfConns (zip connIds rs)
  forM_ (L.nonEmpty connIds') $ \connIds'' ->
    atomically $ writeTBQueue (ntfSubQ ns) (cmd, connIds'')
  forM_ (L.nonEmpty errs) $ notifySub c . ERRS
  where
    enabledNtfConns :: [(ConnId, Either StoreError (Maybe (ConnData, ConnectionMode)))] -> ([ConnId], [(ConnId, AgentErrorType)])
    enabledNtfConns = foldr addEnabledConn ([], [])
      where
        addEnabledConn ::
          (ConnId, Either StoreError (Maybe (ConnData, ConnectionMode))) ->
          ([ConnId], [(ConnId, AgentErrorType)]) ->
          ([ConnId], [(ConnId, AgentErrorType)])
        addEnabledConn cData_ (cIds, errs) = case cData_ of
          (_, Right (Just (ConnData {connId, enableNtfs}, _))) -> if enableNtfs then (connId : cIds, errs) else (cIds, errs)
          (connId, Right Nothing) -> (cIds, (connId, INTERNAL "no connection data") : errs)
          (connId, Left e) -> (cIds, (connId, INTERNAL (show e)) : errs)

setNtfServers :: AgentClient -> [NtfServer] -> IO ()
setNtfServers c = atomically . writeTVar (ntfServers c)
{-# INLINE setNtfServers #-}

resetAgentServersStats' :: AgentClient -> AM ()
resetAgentServersStats' c@AgentClient {smpServersStats, xftpServersStats, srvStatsStartedAt} = do
  startedAt <- liftIO getCurrentTime
  atomically $ writeTVar srvStatsStartedAt startedAt
  atomically $ TM.clear smpServersStats
  atomically $ TM.clear xftpServersStats
  withStore' c (`resetServersStats` startedAt)

-- | Activate operations
foregroundAgent :: AgentClient -> IO ()
foregroundAgent c = do
  atomically $ writeTVar (agentState c) ASForeground
  mapM_ activate $ reverse agentOperations
  where
    activate opSel = atomically $ modifyTVar' (opSel c) $ \s -> s {opSuspended = False}

-- | Suspend operations with max delay to deliver pending messages
suspendAgent :: AgentClient -> Int -> IO ()
suspendAgent c 0 = do
  atomically $ writeTVar (agentState c) ASSuspended
  mapM_ suspend agentOperations
  where
    suspend opSel = atomically $ modifyTVar' (opSel c) $ \s -> s {opSuspended = True}
suspendAgent c@AgentClient {agentState = as} maxDelay = do
  state <-
    atomically $ do
      writeTVar as ASSuspending
      suspendOperation c AONtfNetwork $ pure ()
      suspendOperation c AORcvNetwork $
        suspendOperation c AOSndFiles $
          suspendMsgDelivery c
      readTVar as
  when (state == ASSuspending) $ do
    void . forkIO $ removeDeletedOrFailedSndFilesInProgress c
    void . forkIO $ do
      threadDelay maxDelay
      -- liftIO $ putStrLn "suspendAgent after timeout"
      atomically . whenSuspending c $ do
        -- unsafeIOToSTM $ putStrLn $ "in timeout: suspendSendingAndDatabase"
        suspendSendingAndDatabase c

execAgentStoreSQL :: AgentClient -> Text -> AE [Text]
execAgentStoreSQL c sql = withAgentEnv c $ withStore' c (`execSQL` sql)

getAgentMigrations :: AgentClient -> AE [UpMigration]
getAgentMigrations c = withAgentEnv c $ map upMigration <$> withStore' c (getCurrentMigrations Nothing)

debugAgentLocks :: AgentClient -> IO AgentLocks
debugAgentLocks AgentClient {connLocks = cs, invLocks = is, deleteLock = d} = do
  connLocks <- getLocks cs
  invLocks <- getLocks is
  delLock <- atomically $ tryReadTMVar d
  pure AgentLocks {connLocks, invLocks, delLock}
  where
    getLocks ls = atomically $ M.mapKeys (safeDecodeUtf8 . strEncode) . M.mapMaybe id <$> (mapM tryReadTMVar =<< readTVar ls)

getSMPServer :: AgentClient -> UserId -> AM SMPServerWithAuth
getSMPServer c userId = getNextSMPServer c userId []
{-# INLINE getSMPServer #-}

getNextSMPServer :: AgentClient -> UserId -> [SMPServer] -> AM SMPServerWithAuth
getNextSMPServer c userId = getNextServer c userId storageSrvs
{-# INLINE getNextSMPServer #-}

subscriber :: AgentClient -> AM' ()
-- | Passes the LEASE events to the client, in their order (see leaseQ).
leaseNotifier :: AgentClient -> AM' ()
leaseNotifier AgentClient {leaseQ, subQ} = forever $ atomically (readTQueue leaseQ) >>= atomically . writeTBQueue subQ

subscriber c@AgentClient {msgQ, subQ, rcvBusy, rcvDone} = run $ forever $ do
  t <- atomically $ readTBQueue msgQ <* writeTVar rcvBusy True
  -- the lease fence waits until what was received is processed
  agentOperationBracket c AORcvNetwork waitUntilActive (processSMPTransmissions c t)
    `E.finally` atomically (writeTVar rcvBusy False >> modifyTVar' rcvDone (+ 1))
  where
    run a = a `catchOwn` \e -> notify $ CRITICAL True $ "Agent subscriber stopped: " <> show e
    notify err = atomically $ writeTBQueue subQ ("", "", AEvt SAEConn $ ERR err)

-- | While the device is in use, the sessions of the device connections are confirmed before the fence needs it.
leaseFenceMonitor :: AgentClient -> AM' ()
leaseFenceMonitor c = do
  FenceConfig {fenceInterval} <- asks $ leaseFence . config
  forever $ do
    liftIO $ threadDelay' $ diffToMicroseconds $ fenceInterval / 4
    active <- liftIO $ E.tryAny $ waitUntilActive c
    foreground <- (ASForeground ==) <$> readTVarIO (agentState c)
    when (isRight active && foreground) $ void $ E.tryAny $ confirmLeaseFence c

maxRatchetKeyHashes :: Int
maxRatchetKeyHashes = 100

cleanupManager :: AgentClient -> AM' ()
cleanupManager c@AgentClient {subQ} = do
  AgentConfig {initialCleanupDelay, cleanupInterval = int, storedMsgDataTTL = ttl, cleanupBatchSize = limit} <-
    asks config
  liftIO $ threadDelay' initialCleanupDelay
  forever $ waitActive $ do
    run ERR deleteConns
    run ERR $ withStore' c $ \db -> deleteRcvMsgHashesExpired db ttl limit
    run ERR $ withStore' c $ \db -> deleteSndMsgsExpired db ttl limit
    run ERR $ withStore' c $ \db -> deleteRatchetKeyHashesExpired db ttl maxRatchetKeyHashes
    run ERR $ withStore' c (`deleteExpiredNtfTokensToDelete` ttl)
    run RFERR deleteRcvFilesExpired
    run RFERR deleteRcvFilesDeleted
    run RFERR deleteRcvFilesTmpPaths
    run SFERR deleteSndFilesExpired
    run SFERR deleteSndFilesDeleted
    run SFERR deleteSndFilesPrefixPaths
    run SFERR deleteExpiredReplicasForDeletion
    run ERR deleteExpiredServiceReqs
    run ERR expireEndedRcvQueues
    liftIO $ threadDelay' int
  where
    run :: forall e. AEntityI e => (AgentErrorType -> AEvent e) -> AM () -> AM' ()
    run err a = do
      waitActive . runExceptT $ a `catchAllErrors` (notify "" . err)
      step <- asks $ cleanupStepInterval . config
      liftIO $ threadDelay step
    -- we are catching it to avoid CRITICAL errors in tests when this is the only remaining handle to active
    waitActive :: ReaderT Env IO a -> AM' ()
    waitActive a = liftIO (E.tryAny $ waitUntilActive c) >>= either (\_ -> pure ()) (\_ -> void a)
    deleteConns =
      withLock (deleteLock c) "cleanupManager" $ do
        void $ withStore' c getDeletedConnIds >>= deleteDeletedConns c
        void $ withStore' c getDeletedWaitingDeliveryConnIds >>= deleteDeletedWaitingDeliveryConns c
        withStore' c deleteUsersWithoutConns >>= mapM_ (notify "" . DEL_USER)
    deleteRcvFilesExpired = do
      rcvFilesTTL <- asks $ rcvFilesTTL . config
      rcvExpired <- withStore' c (`getRcvFilesExpired` rcvFilesTTL)
      forM_ rcvExpired $ \(dbId, entId, p) -> flip catchAllErrors (notify entId . RFERR) $ do
        lift $ removePath =<< toFSFilePath p
        withStore' c (`deleteRcvFile'` dbId)
    deleteRcvFilesDeleted = do
      rcvDeleted <- withStore' c getCleanupRcvFilesDeleted
      forM_ rcvDeleted $ \(dbId, entId, p) -> flip catchAllErrors (notify entId . RFERR) $ do
        lift $ removePath =<< toFSFilePath p
        withStore' c (`deleteRcvFile'` dbId)
    deleteRcvFilesTmpPaths = do
      rcvTmpPaths <- withStore' c getCleanupRcvFilesTmpPaths
      forM_ rcvTmpPaths $ \(dbId, entId, p) -> flip catchAllErrors (notify entId . RFERR) $ do
        lift $ removePath =<< toFSFilePath p
        withStore' c (`updateRcvFileNoTmpPath` dbId)
    deleteSndFilesExpired = do
      sndFilesTTL <- asks $ sndFilesTTL . config
      sndExpired <- withStore' c (`getSndFilesExpired` sndFilesTTL)
      forM_ sndExpired $ \(dbId, entId, p) -> flip catchAllErrors (notify entId . SFERR) $ do
        atomically $ removeSndFileInProgress c entId
        lift . forM_ p $ removePath <=< toFSFilePath
        withStore' c (`deleteSndFile'` dbId)
    deleteSndFilesDeleted = do
      sndDeleted <- withStore' c getCleanupSndFilesDeleted
      forM_ sndDeleted $ \(dbId, entId, p) -> flip catchAllErrors (notify entId . SFERR) $ do
        lift . forM_ p $ removePath <=< toFSFilePath
        withStore' c (`deleteSndFile'` dbId)
    deleteSndFilesPrefixPaths = do
      sndPrefixPaths <- withStore' c getCleanupSndFilesPrefixPaths
      forM_ sndPrefixPaths $ \(dbId, entId, p) -> flip catchAllErrors (notify entId . SFERR) $ do
        lift $ removePath =<< toFSFilePath p
        withStore' c (`updateSndFileNoPrefixPath` dbId)
    deleteExpiredReplicasForDeletion = do
      rcvFilesTTL <- asks $ rcvFilesTTL . config
      withStore' c (`deleteDeletedSndChunkReplicasExpired` rcvFilesTTL)
    deleteExpiredServiceReqs = do
      serviceResponseTimeout <- asks $ serviceResponseTimeout . config
      now <- liftIO getCurrentTime
      expiredConns <- withStore' c $ \db -> do
        deleteExpiredServiceRequests db $ addUTCTime (negate serviceResponseTimeout) now
        getExpiredServiceConns db now
      deleteConnectionsAsync' c False expiredConns
    expireEndedRcvQueues = do
      maxErrs <- asks $ deleteErrorCount . config
      connIds <- withStore' c getEndedRcvQueueConnIds
      forM_ connIds $ \connId -> flip catchAllErrors (notify connId . ERR) $
        withConnLock c connId "cleanupManager" $
          withStore c (`getConn` connId) >>= \case
            SomeConn _ (DuplexConnection _ rqs _) -> do
              let (ended, current) = L.partition ((Just RSReceivedQEND ==) . rcvSwchStatus) rqs
              -- On a connection to another device of the user an old queue is given up only while it is subscribed
              -- and none of its messages waits for its acknowledgement: its router delivered what it had. A message
              -- that its router accepted before the rotation is in this queue only, and it can be a notice of a
              -- forced takeover: while the router cannot be reached the queue stays, and the lease fence, which waits
              -- for the subscriptions of all queues of the device connections, stays closed (deviceFenceOpen; E9f3;
              -- E8, F16, 2).
              isDevice <- withStore' c (`connIsDevice` connId)
              let readOut rq =
                    atomically $
                      (&&) <$> hasActiveSubscription c rq <*> (not <$> TM.member (qServer rq, queueId rq) (deviceUnacked c))
              whenM (anyM $ map (atomically . hasActiveSubscription c) current) $
                forM_ ended $ \rq -> whenM (if isDevice then readOut rq else pure True) $
                  if deleteErrors rq + 1 < maxErrs
                    then withStore' c (`incRcvDeleteErrors` rq)
                    else deleteRcvQueueAsync c rq
            _ -> pure ()
    notify :: forall e. AEntityI e => AEntityId -> AEvent e -> AM ()
    notify entId cmd = atomically $ writeTBQueue subQ ("", entId, AEvt (sAEntity @e) cmd)

data ACKd = ACKd | ACKPending

-- | Make sure to ACK or throw in each message processing branch
-- It cannot be finally, as sometimes it needs to be ACK+DEL,
-- and sometimes ACK has to be sent from the consumer.
processSMPTransmissions :: AgentClient -> ServerTransmissionBatch SMPVersion ErrorType BrokerMsg -> AM' ()
processSMPTransmissions c@AgentClient {subQ, smpServersStats} (tSess@(userId, srv, _), THandleParams {thAuth, sessionId = sessId}, ts) = do
  upConnIds <- newTVarIO []
  serviceRQs <- newTVarIO ([] :: [RcvQueue])
  forM_ ts $ \(entId, t) -> case t of
    STEvent msgOrErr
      | entId == SMP.NoEntity -> case msgOrErr of
          Right msg -> case msg of
            SMP.ALLS -> notifySub c $ SERVICE_ALL srv
            SMP.ERR e -> notifyErr "" $ PCEProtocolError e
            _ -> logError $ "unexpected event: " <> tshow msg
          Left e -> notifyErr "" e
      | otherwise -> withRcvConn entId $ \rq@RcvQueue {connId} conn -> case msgOrErr of
          Right msg -> runProcessSMP rq conn (toConnData conn) msg
          Left e -> lift $ do
            processClientNotice rq e
            notifyErr connId e
    STResponse (Cmd SRecipient cmd) respOrErr ->
      withRcvConn entId $ \rq conn -> case cmd of
        SMP.SUB -> case respOrErr of
          Right SMP.OK -> liftIO $ processSubOk rq upConnIds serviceRQs Nothing
          Right (SMP.SOK serviceId_) -> liftIO $ processSubOk rq upConnIds serviceRQs serviceId_
          Right msg@SMP.MSG {} -> do
            liftIO $ processSubOk rq upConnIds serviceRQs Nothing -- the connection is UP even when processing this particular message fails
            runProcessSMP rq conn (toConnData conn) msg
          Right r -> lift $ processSubErr rq $ unexpectedResponse r
          Left e -> lift $ unless (temporaryClientError e) $ processSubErr rq e -- timeout/network was already reported
        SMP.ACK _ -> case respOrErr of
          Right msg@SMP.MSG {} -> runProcessSMP rq conn (toConnData conn) msg
          _ -> pure () -- TODO process OK response to ACK
        _ -> pure () -- TODO process expired response to DEL
    STResponse {} -> pure () -- TODO process expired responses to sent messages
    STUnexpectedError e -> do
      logServer "<--" c srv entId $ "error: " <> bshow e
      notifyErr "" e
  connIds <- readTVarIO upConnIds
  unless (null connIds) $ do
    notify' "" $ UP srv connIds
    incSMPServerStat' c userId srv connSubscribed $ length connIds
  readTVarIO serviceRQs >>= processRcvServiceAssocs c srv
  where
    withRcvConn :: SMP.RecipientId -> (forall c. RcvQueue -> Connection c -> AM ()) -> AM' ()
    withRcvConn rId a = do
      tryAllErrors' (withStore c $ \db -> getRcvConn db srv rId) >>= \case
        Left e -> notify' "" (ERR e)
        Right (rq@RcvQueue {connId}, SomeConn _ conn) ->
          tryAllErrors' (a rq conn) >>= \case
            Left e -> notify' connId (ERR e)
            Right () -> pure ()
    processSubOk :: RcvQueue -> TVar [ConnId] -> TVar [RcvQueue] -> Maybe SMP.ServiceId -> IO ()
    processSubOk rq@RcvQueue {connId} upConnIds serviceRQs serviceId_ = do
      srvStats <- getSrvStats
      atomically . whenM (isPendingSub srvStats rq) $ do
        SS.addActiveSub tSess sessId serviceId_ rq $ currentSubs c
        modifyTVar' upConnIds (connId :)
        when (isJust serviceId_ && serviceId_ == clientServiceId_) $ modifyTVar' serviceRQs (rq :)
    clientServiceId_ = (\THClientService {serviceId} -> serviceId) <$> (clientService =<< thAuth)
    processSubErr :: RcvQueue -> SMPClientError -> AM' ()
    processSubErr rq@RcvQueue {connId} e = do
      srvStats <- liftIO getSrvStats
      atomically . whenM (isPendingSub srvStats rq) $
        failSubscription c tSess rq e >> modifyTVar' (connSubErrs srvStats) (+ 1)
      processClientNotice rq e
      notifyErr connId e
    isPendingSub :: AgentSMPServerStats -> RcvQueue -> STM Bool
    isPendingSub srvStats rq = do
      pending <- (&&) <$> SS.hasPendingSub tSess (queueId rq) (currentSubs c) <*> activeClientSession c tSess sessId
      unless pending $ modifyTVar' (connSubIgnored srvStats) (+ 1)
      pure pending
    getSrvStats :: IO AgentSMPServerStats
    getSrvStats = either id id <$> TM.lookupOrInsertIO (userId, srv) newAgentSMPServerStats smpServersStats
    processClientNotice rq e =
      forM_ (smpErrorClientNotice e) $ \notice_ ->
        E.bracket_
          (atomically $ takeTMVar $ clientNoticesLock c)
          (atomically $ putTMVar (clientNoticesLock c) ())
          (processClientNotices c tSess [(rcvQueueSub rq, notice_)])
    notify' :: forall e m. (AEntityI e, MonadIO m) => ConnId -> AEvent e -> m ()
    notify' connId msg = atomically $ writeTBQueue subQ ("", connId, AEvt (sAEntity @e) msg)
    notifyErr :: ConnId -> SMPClientError -> AM' ()
    notifyErr connId = notify' connId . ERR . protocolClientError SMP (B.unpack $ strEncode srv)
    runProcessSMP :: RcvQueue -> Connection c -> ConnData -> BrokerMsg -> AM ()
    runProcessSMP rq conn cData msg = do
      pending <- newTVarIO []
      processSMP rq conn cData msg pending
      mapM_ (atomically . writeTBQueue subQ) . reverse =<< readTVarIO pending
    processSMP :: forall c. RcvQueue -> Connection c -> ConnData -> BrokerMsg -> TVar [ATransmission] -> AM ()
    processSMP
      rq@RcvQueue {rcvId = rId, queueMode, e2ePrivKey, e2eDhSecret, status, smpClientVersion = agreedClientVerion}
      conn
      cData@ConnData {connId, connAgentVersion = agreedAgentVersion, ratchetSyncState = rss}
      smpMsg
      pendingMsgs =
        withConnLock c connId "processSMP" $ case smpMsg of
          -- a message to a connection held by another device stays at the router for the holder:
          -- it is not processed and not acknowledged
          SMP.MSG msg@SMP.RcvMessage {msgId = srvMsgId} -> whenM (withStore' c (`connHeld` connId)) $ whenM rcvFenceOpen $ unlessM holdForOldQueue $ do
            incSMPServerStat c userId srv recvMsgs
            void . handleNotifyAck $ do
              msg' <- decryptSMPMessage rq msg
              handleNotifyAck $ case msg' of
                SMP.ClientRcvMsgBody {msgTs = srvTs, msgFlags, msgBody} -> processClientMsg srvTs msgFlags msgBody
                SMP.ClientRcvMsgQuota {} -> queueDrained >> ack
            where
              -- R-FENCE: the holder reads the queue of a leased connection only while the fence is open.
              -- The message it does not read is not acknowledged: the router delivers it again when the queue
              -- is subscribed, and it is subscribed when the fence opens.
              -- A message from another device is not acknowledged yet: it closes the fence.
              rcvFenceOpen =
                ifM
                  (withStore' c (`connIsDevice` connId))
                  (True <$ atomically (TM.insert (srv, rId) srvMsgId $ deviceUnacked c))
                  (ifM (lift $ leaseFenceOpen c fenceReceive connId) (pure True) (False <$ (lift (logFenceClosed c connId "receive") >> subscribeLater)))
              -- E8, F18, Q2 (E9f3): on a connection to another device of the user the messages of a new queue are read
              -- only when the queue that it replaces is finished (QEND was read on it, and it is deleted). A message
              -- that the router of the old queue accepted before the other device processed QADD is only in the old
              -- queue, and the later messages are in the new one too: read first, they would be processed before it.
              -- The lease messages of a device are read in their order (PARK-DONE, F13, F15). The message stays at the
              -- router (subscribeLater), and it is not acknowledged: it closes the lease fence meanwhile
              -- (rcvFenceOpen). The device that sends removes the old queue only when QEND was sent to it (AM_QEND_).
              holdForOldQueue = case conn of
                DuplexConnection _ rqs _
                  | any (\q -> dbQId q /= dbQId rq && isJust (rcvSwchStatus q)) rqs ->
                      ifM
                        (withStore' c (`connIsDevice` connId))
                        (True <$ (logServer "<--" c srv rId "MSG held: the replaced queue is not finished" >> subscribeLater))
                        (pure False)
                _ -> pure False
              -- The message stays at the router: it is delivered again when the queue is subscribed again.
              -- That is done a moment later and whatever the state of the subscription is now: when this message
              -- came during another subscription of the queue, the answer to it marks the queue as subscribed after
              -- this, and without a new subscription the message would stay at the router until the next connection.
              -- Under the lock of the connection, and only while this device has it (see acceptGrant).
              subscribeLater = void . lift . forkIO $ do
                liftIO $ threadDelay 1000000
                void . tryAllErrors' $ withConnLock c connId "subscribeLater" $
                  whenM (withStore' c (`connHeld` connId)) $ do
                    atomically $ do
                      SS.deleteSub tSess rId $ currentSubs c
                      SS.addPendingSub tSess (rcvQueueSub rq) $ currentSubs c
                    lift $ resubscribeSMPSession c tSess
              queueDrained = case conn of
                DuplexConnection _ _ sqs -> void $ enqueueMessages c cData sqs SMP.noMsgFlags $ A_QCONT (sndAddress rq)
                _ -> pure ()
              processClientMsg srvTs msgFlags msgBody = do
                clientMsg@SMP.ClientMsgEnvelope {cmHeader = SMP.PubHeader phVer e2ePubKey_} <-
                  parseMessage "4" msgBody
                clientVRange <- asks $ smpClientVRange . config
                unless (phVer `isCompatible` clientVRange || phVer <= agreedClientVerion) . throwE $ AGENT A_VERSION
                case (e2eDhSecret, e2ePubKey_) of
                  (Nothing, Just e2ePubKey) -> do
                    let e2eDh = C.dh' e2ePubKey e2ePrivKey
                    decryptClientMessage e2eDh clientMsg >>= \case
                      (SMP.PHConfirmation senderKey, AgentConfirmation {e2eEncryption_, encConnInfo, agentVersion}) ->
                        smpConfirmation srvMsgId conn (Just senderKey) e2ePubKey e2eEncryption_ encConnInfo phVer agentVersion >> ack
                      (SMP.PHEmpty, AgentConfirmation {e2eEncryption_, encConnInfo, agentVersion})
                        | senderCanSecure queueMode -> smpConfirmation srvMsgId conn Nothing e2ePubKey e2eEncryption_ encConnInfo phVer agentVersion >> ack
                        | otherwise -> prohibited "handshake: missing sender key" >> ack
                      (SMP.PHEmpty, AgentInvitation {connReq, connInfo}) ->
                        smpInvitation srvMsgId conn connReq connInfo >> ack
                      (SMP.PHEmpty, AgentContactRequest {agentVersion, e2eSndParams, ratchetKeyId, encConnInfo}) ->
                        smpContactRequest srvMsgId conn agentVersion e2eSndParams ratchetKeyId encConnInfo phVer >> ack
                      _ -> prohibited "handshake: incorrect state" >> ack
                  (Just e2eDh, Nothing) -> do
                    decryptClientMessage e2eDh clientMsg >>= \case
                      (SMP.PHEmpty, AgentRatchetKey {agentVersion, e2eEncryption, info}) -> do
                        conn' <- updateConnVersion conn cData agentVersion
                        qDuplex conn' "AgentRatchetKey" $ \a -> newRatchetKey e2eEncryption info a >> ack
                      (SMP.PHEmpty, AgentMsgEnvelope {agentVersion, encAgentMessage}) -> do
                        conn' <- updateConnVersion conn cData agentVersion
                        -- primary queue is set as Active in helloMsg, below is to set additional queues Active
                        let RcvQueue {primary, dbReplaceQueueId} = rq
                        unless (status == Active) . withStore' c $ \db -> setRcvQueueStatus db rq Active
                        case (conn', dbReplaceQueueId) of
                          (DuplexConnection _ rqs _, Just replacedId) -> do
                            when primary . withStore' c $ \db -> setRcvQueuePrimary db connId rq
                            case find ((replacedId ==) . dbQId) rqs of
                              Just rq'@RcvQueue {server, rcvId} -> do
                                checkRQSwchStatus rq' RSSendingQUSE
                                void $ withStore' c $ \db -> setRcvSwitchStatus db rq' $ Just RSReceivedMessage
                                enqueueCommand c "" connId (Just server) $ AInternalCommand $ ICQDelete rcvId
                              _ -> notify . ERR . AGENT $ A_QUEUE "replaced RcvQueue not found in connection"
                          _ -> pure ()
                        let encryptedMsgHash = C.sha256Hash encAgentMessage
                        g <- asks random
                        tryAllErrors (agentClientMsg g encryptedMsgHash) >>= \case
                          Right (Just (msgId, msgMeta, aMessage, rcPrev)) -> do
                            conn'' <- resetRatchetSync
                            case aMessage of
                              HELLO -> helloMsg srvMsgId msgMeta conn'' >> ackDel msgId
                              -- note that there is no ACK sent for A_MSG, it is sent with agent's user ACK command
                              A_MSG body -> do
                                logServer "<--" c srv rId $ "MSG <MSG>:" <> logSecret' (SMP.unMsgId srvMsgId)
                                deviceMsgBody c connId body >>= \case
                                  Right body' -> notify (MSG msgMeta msgFlags body') >> ackDevice
                                  Left leaseMsg -> processLeaseMsg c conn leaseMsg >> ackDel msgId
                              A_RCVD rcpts -> qDuplex conn'' "RCVD" $ messagesRcvd rcpts msgMeta
                              A_QCONT addr -> notifyIntegrity msgMeta >> qDuplexAckDel conn'' "QCONT" (continueSending srvMsgId addr)
                              QADD qs -> notifyIntegrity msgMeta >> qDuplexAckDel conn'' "QADD" (qAddMsg srvMsgId qs)
                              QKEY qs -> notifyIntegrity msgMeta >> qDuplexAckDel conn'' "QKEY" (qKeyMsg srvMsgId qs)
                              QUSE qs -> notifyIntegrity msgMeta >> qDuplexAckDel conn'' "QUSE" (qUseMsg srvMsgId qs)
                              -- no action needed for QTEST
                              -- any message in the new queue will mark it active and trigger deletion of the old queue
                              QTEST _ -> notifyIntegrity msgMeta >> logServer "<--" c srv rId ("MSG <QTEST>:" <> logSecret' (SMP.unMsgId srvMsgId)) >> ackDel msgId
                              QEND addrs -> qDuplexAckDel conn'' "QEND" $ qEndMsg srvMsgId addrs
                              -- R-REPORT (E9vf3b): a kept report is acted on after the EREADY of this device is queued
                              EREADY _ -> qDuplexAckDel conn'' "EREADY" $ \cn -> ereadyMsg rcPrev cn >> leaseReportOnSync c connId
                            where
                              qDuplexAckDel :: Connection c -> String -> (Connection 'CDuplex -> AM ()) -> AM ACKd
                              qDuplexAckDel conn'' name a = qDuplex conn'' name a >> ackDel msgId
                              resetRatchetSync :: AM (Connection c)
                              resetRatchetSync
                                | rss `notElem` ([RSOk, RSStarted] :: [RatchetSyncState]) = ifM ((RSStarted ==) <$> getRatchetSyncState) (pure conn') $ do
                                    let cData'' = (toConnData conn') {ratchetSyncState = RSOk} :: ConnData
                                        conn'' = updateConnection cData'' conn'
                                    cStats <- connectionStats c conn''
                                    -- the ratchet is agreed again: on a connection to another device of the user, what
                                    -- this device knows of the leases is sent again, then its end and the confirmation.
                                    -- The other device can have lost a message of this one (E9f3; E8, F18, Q1). Both
                                    -- devices come here, each at the first message of the other after the ratchet was
                                    -- agreed. Before the state is set: when sending fails, the next message comes here
                                    -- again and sends it all again (what was sent twice gives the same result there),
                                    -- as this message is processed again only as a duplicate (E8, F19, (1a)).
                                    case conn'' of
                                      DuplexConnection cData3 _ sqs ->
                                        whenM (withStore' c (`connIsDevice` connId)) $
                                          deviceLeaseState c connId True >>= mapM_ (enqueueMessages c cData3 sqs SMP.noMsgFlags . A_MSG . smpEncode . DMLease)
                                      _ -> pure ()
                                    notify $ RSYNC RSOk Nothing cStats
                                    withStore' c $ \db -> setConnRatchetSync db connId RSOk
                                    -- R-REPORT (E9vf3b): a report kept while the keys were agreed is acted on now, or,
                                    -- at an EREADY, after this device queued its own EREADY (ereadyMsg): the device
                                    -- whose ratchet was initialised as receiving reaches RSOk at the other side's EREADY
                                    -- and answers it with one, which ends the agreement at the other side. A ratchet key
                                    -- sent before that answer comes to the other side while it is RSAgreed: it agrees the
                                    -- new keys without ever reaching RSOk with the old ones (b25, RCRelayed).
                                    case aMessage of
                                      EREADY _ -> pure ()
                                      _ -> leaseReportOnSync c connId
                                    pure conn''
                                | otherwise = pure conn'
                          Right Nothing -> prohibited "msg: bad agent msg" >> ack
                          Left e@(AGENT A_DUPLICATE {}) -> do
                            incSMPServerStat c userId srv recvDuplicates
                            withStore' c (\db -> getLastMsg db connId srvMsgId) >>= \case
                              Just RcvMsg {internalId, msgMeta, msgBody = agentMsgBody, userAck}
                                | userAck -> ackDel internalId
                                | otherwise -> do
                                    attempts <- withStore' c $ \db -> incMsgRcvAttempts db connId internalId
                                    AgentConfig {rcvExpireCount, rcvExpireInterval} <- asks config
                                    let firstTs = snd $ recipient msgMeta
                                        brokerTs = snd $ broker msgMeta
                                    now <- liftIO getCurrentTime
                                    -- not on a connection to another device of the user: a lease message that is
                                    -- not processed is not dropped (E9f3; E8, F18, Q1)
                                    isDevice <- withStore' c (`connIsDevice` connId)
                                    if not isDevice && attempts >= rcvExpireCount && diffUTCTime now firstTs >= rcvExpireInterval
                                      then do
                                        notify $ ERR (AGENT $ A_DUPLICATE $ Just DroppedMsg {brokerTs, attempts})
                                        ackDel internalId
                                      else
                                        liftEither (parse smpP (AGENT $ A_MESSAGE "parse msg body 1") agentMsgBody) >>= \case
                                          AgentMessage _ (A_MSG body) -> do
                                            logServer "<--" c srv rId $ "MSG <MSG>:" <> logSecret' (SMP.unMsgId srvMsgId)
                                            deviceMsgBody c connId body >>= \case
                                              -- from another device: the client got it when it came first or, after a
                                              -- restart, from the store (redeliverDeviceMsgs); the router has it only
                                              -- because its acknowledgement failed
                                              Right body' ->
                                                ifM
                                                  (withStore' c (`connIsDevice` connId))
                                                  ack
                                                  (notify (MSG msgMeta {redelivered = True} msgFlags body') $> ACKPending)
                                              -- a lease message is acknowledged after it is processed: this one was not processed
                                              Left leaseMsg -> processLeaseMsg c conn leaseMsg >> ackDel internalId
                                          AgentMessage _ (A_RCVD rcpts) -> qDuplex conn' "RCVD" $ messagesRcvd rcpts msgMeta {redelivered = True}
                                          _ -> ackDel internalId
                              _ -> checkDuplicateHash e encryptedMsgHash >> ack
                          Left (AGENT (A_CRYPTO e)) -> do
                            incSMPServerStat c userId srv recvCryptoErrs
                            exists <- withStore' c $ \db -> checkRcvMsgHashExists db connId encryptedMsgHash
                            -- E8, F18, Q1 (E9f3): a message of another device of the user that is lost here can have
                            -- been a notice of a forced takeover or of a removal. The lease fence of the user is closed
                            -- (deviceFenceOpen) until the device sent what it knows of the leases again after the
                            -- ratchet was agreed again (deviceLeaseState); recorded before it is acknowledged.
                            onDevice <- withStore' c (`connIsDevice` connId)
                            unless exists $ when onDevice $ withStore' c (`markDeviceRcvLost` connId)
                            unless exists $ notifySync onDevice
                            ack
                            where
                              notifySync :: Bool -> AM ()
                              notifySync onDevice = qDuplex conn' "AGENT A_CRYPTO error" $ \connDuplex -> do
                                -- E8, F19, Q2 (E9f3): on a connection to another device of the user every message that
                                -- cannot be decrypted is lost (an error that upstream lets pass without a resync,
                                -- RSAllowed, too), and the other device sends its leases again only after a resync
                                -- (resetRatchetSync): the client must synchronize the ratchet.
                                let rss' = case cryptoErrToSyncState e of
                                      RSAllowed | onDevice -> RSRequired
                                      rss0 -> rss0
                                whenM ((`elem` ([RSOk, RSAllowed, RSRequired] :: [RatchetSyncState])) <$> getRatchetSyncState) $ do
                                  let cData'' = (toConnData conn') {ratchetSyncState = rss'} :: ConnData
                                      conn'' = updateConnection cData'' connDuplex
                                  cStats <- connectionStats c conn''
                                  notify $ RSYNC rss' (Just e) cStats
                                  withStore' c $ \db -> setConnRatchetSync db connId rss'
                          Left e -> do
                            incSMPServerStat c userId srv recvErrs
                            checkDuplicateHash e encryptedMsgHash >> ack
                        where
                          checkDuplicateHash :: AgentErrorType -> ByteString -> AM ()
                          checkDuplicateHash e encryptedMsgHash =
                            unlessM (withStore' c $ \db -> checkRcvMsgHashExists db connId encryptedMsgHash) $
                              throwE e
                          agentClientMsg :: TVar ChaChaDRG -> ByteString -> AM (Maybe (InternalId, MsgMeta, AMessage, CR.RatchetX448))
                          agentClientMsg g encryptedMsgHash = withStore c $ \db -> runExceptT $ do
                            liftIO $ lockConnForUpdate db connId
                            rc <- ExceptT $ getRatchetForUpdate db connId -- ratchet state pre-decryption - required for processing EREADY
                            (agentMsgBody, pqEncryption) <- agentRatchetDecrypt' g db connId rc encAgentMessage
                            liftEither (parse smpP (SEAgentError $ AGENT $ A_MESSAGE "parse msg body 2") agentMsgBody) >>= \case
                              agentMsg@(AgentMessage APrivHeader {sndMsgId, prevMsgHash} aMessage) -> do
                                let msgType = agentMessageType agentMsg
                                    internalHash = C.sha256Hash agentMsgBody
                                internalTs <- liftIO getCurrentTime
                                (internalId, internalRcvId, prevExtSndId, prevRcvMsgHash) <- liftIO $ updateRcvIds db connId
                                let integrity = checkMsgIntegrity prevExtSndId sndMsgId prevRcvMsgHash prevMsgHash
                                    recipient = (unId internalId, internalTs)
                                    broker = (srvMsgId, systemToUTCTime srvTs)
                                    msgMeta = MsgMeta {integrity, recipient, broker, sndMsgId, pqEncryption, redelivered = False}
                                    rcvMsg = RcvMsgData {msgMeta, msgType, msgFlags, msgBody = agentMsgBody, internalRcvId, internalHash, externalPrevSndHash = prevMsgHash, encryptedMsgHash}
                                liftIO $ createRcvMsg db connId rq rcvMsg
                                pure $ Just (internalId, msgMeta, aMessage, rc)
                              _ -> pure Nothing
                      _ -> prohibited "msg: bad client msg" >> ack
                  (Just e2eDh, Just _) ->
                    decryptClientMessage e2eDh clientMsg >>= \case
                      -- this is a repeated confirmation delivery because ack failed to be sent
                      (_, AgentConfirmation {}) -> ack
                      (_, AgentContactRequest {}) -> ack
                      _ -> prohibited "msg: public header" >> ack
                  (Nothing, Nothing) -> prohibited "msg: no keys" >> ack
              updateConnVersion :: Connection c -> ConnData -> VersionSMPA -> AM (Connection c)
              updateConnVersion conn' cData' msgAgentVersion = do
                aVRange <- asks $ smpAgentVRange . config
                let msgAVRange = fromMaybe (versionToRange msgAgentVersion) $ safeVersionRange (minVersion aVRange) msgAgentVersion
                case msgAVRange `compatibleVersion` aVRange of
                  Just (Compatible av)
                    | av > agreedAgentVersion -> do
                        withStore' c $ \db -> setConnAgentVersion db connId av
                        let cData'' = cData' {connAgentVersion = av} :: ConnData
                        pure $ updateConnection cData'' conn'
                    | otherwise -> pure conn'
                  Nothing -> pure conn'
              ack :: AM ACKd
              ack = enqueueCmd (ICAck rId srvMsgId) $> ACKd
              -- A message from another device of the user is acknowledged to the router when it is stored, not when
              -- the client acknowledges it: the next message of the queue comes at once, and the fence of the holder
              -- (R-FENCE) waits only for what the agent did not read. The lease messages in it are processed before
              -- this, as before. The client gets what it did not acknowledge from the store when the agent starts
              -- (redeliverDeviceMsgs), and its acknowledgement does not go to the router (ackMessage').
              ackDevice :: AM ACKd
              ackDevice = ifM (withStore' c (`connIsDevice` connId)) ack (pure ACKPending)
              ackDel :: InternalId -> AM ACKd
              ackDel aId = enqueueCmd (ICAckDel rId srvMsgId aId) $> ACKd
              -- E8, F18, Q1 (E9f3): a message of another device of the user that was not processed is not acknowledged.
              -- It can be a notice of a forced takeover or of a removal: it stays at the router, and in deviceUnacked,
              -- which keeps the lease fence closed, and it is processed again a moment later (subscribeLater), as a
              -- duplicate when it was stored (the lease messages that were not acknowledged are processed again then).
              handleNotifyAck :: AM ACKd -> AM ACKd
              handleNotifyAck m =
                m `catchAllOwnErrors` \e -> do
                  notify (ERR e)
                  isDevice <- either (const True) id <$> tryAllErrors (withStore' c (`connIsDevice` connId))
                  if isDevice then ACKPending <$ subscribeLater else ack
          SMP.END ->
            atomically (clearFenceWindows c >> ifM (activeClientSession c tSess sessId) (removeSubscription c tSess connId rq $> True) (pure False))
              >>= notifyEnd
            where
              notifyEnd removed
                | removed = notify END >> logServer "<--" c srv rId "END"
                | otherwise = logServer "<--" c srv rId "END from disconnected client - ignored"
          SMP.ENDS n idsHash ->
            atomically (clearFenceWindows c >> ifM (activeClientSession c tSess sessId) (SS.deleteServiceSub tSess (currentSubs c) $> True) (pure False))
              >>= notifyEnd
            where
              notifyEnd removed
                | removed = do
                    forM_ clientServiceId_ $ \serviceId ->
                      notify_ B.empty $ SERVICE_END srv $ ServiceSub serviceId n idsHash
                    logServer "<--" c srv rId "ENDS"
                | otherwise = logServer "<--" c srv rId "ENDS from disconnected client - ignored"
          -- TODO [certs rcv] Possibly, we need to add some flag to connection that it was deleted
          SMP.DELD -> atomically (clearFenceWindows c >> removeSubscription c tSess connId rq) >> notify DELD
          SMP.ERR e -> notify $ ERR $ SMP (B.unpack $ strEncode srv) e
          r -> unexpected r
        where
          notify :: forall e m. (AEntityI e, MonadIO m) => AEvent e -> m ()
          notify = notify_ connId
          notify_ :: forall e m. (AEntityI e, MonadIO m) => ConnId -> AEvent e -> m ()
          notify_ connId' msg =
            let t = ("", connId', AEvt (sAEntity @e) msg)
             in atomically $ ifM (isFullTBQueue subQ) (modifyTVar' pendingMsgs (t :)) (writeTBQueue subQ t)

          prohibited :: Text -> AM ()
          prohibited s = do
            logError $ "prohibited: " <> s
            notify . ERR . AGENT $ A_PROHIBITED $ T.unpack s

          notifyIntegrity :: MsgMeta -> AM ()
          notifyIntegrity mm = when (integrity mm /= MsgOk) $ notify $ MSGERR mm

          enqueueCmd :: InternalCommand -> AM ()
          enqueueCmd = enqueueCommand c "" connId (Just srv) . AInternalCommand

          getRatchetSyncState :: AM RatchetSyncState
          getRatchetSyncState = withStore c (`getConnRatchetSync` connId)

          unexpected :: BrokerMsg -> AM ()
          unexpected r = do
            logServer "<--" c srv rId $ "unexpected: " <> bshow r
            -- TODO add extended information about transmission type once UNEXPECTED has string
            notify . ERR $ BROKER (B.unpack $ strEncode srv) $ UNEXPECTED (take 32 $ show r)

          decryptClientMessage :: C.DhSecretX25519 -> SMP.ClientMsgEnvelope -> AM (SMP.PrivHeader, AgentMsgEnvelope)
          decryptClientMessage e2eDh SMP.ClientMsgEnvelope {cmNonce, cmEncBody} = do
            clientMsg <- liftEither $ agentCbDecrypt e2eDh cmNonce cmEncBody
            SMP.ClientMessage privHeader clientBody <- parseMessage "5" clientMsg
            agentEnvelope <- parseMessage "6" clientBody
            -- Version check is removed here, because when connecting via v1 contact address the agent still sends v2 message,
            -- to allow duplexHandshake mode, in case the receiving agent was updated to v2 after the address was created.
            -- aVRange <- asks $ smpAgentVRange . config
            -- if agentVersion agentEnvelope `isCompatible` aVRange
            --   then pure (privHeader, agentEnvelope)
            --   else throwE $ AGENT A_VERSION
            pure (privHeader, agentEnvelope)

          parseMessage :: Encoding a => String -> ByteString -> AM a
          parseMessage cxt = liftEither . parse smpP (AGENT $ A_MESSAGE $ "parse message " <> cxt)

          -- checking agreed versions to continue connection in case of client/agent version downgrades
          checkConfVersions :: VersionSMPA -> VersionSMPC -> AM ()
          checkConfVersions agentVersion phVer = do
            AgentConfig {smpClientVRange, smpAgentVRange} <- asks config
            let compatible =
                  (agentVersion `isCompatible` smpAgentVRange || agentVersion <= agreedAgentVersion)
                    && (phVer `isCompatible` smpClientVRange || phVer <= agreedClientVerion)
                    && phVer >= min agreedClientVerion (minSMPClientVersion agentVersion)
            unless compatible $ throwE $ AGENT A_VERSION

          smpConfirmation :: SMP.MsgId -> Connection c -> Maybe C.APublicAuthKey -> C.PublicKeyX25519 -> Maybe (CR.SndE2ERatchetParams 'C.X448) -> ByteString -> VersionSMPC -> VersionSMPA -> AM ()
          smpConfirmation srvMsgId conn' senderKey e2ePubKey e2eEncryption encConnInfo phVer agentVersion = do
            logServer "<--" c srv rId $ "MSG <CONF>:" <> logSecret' (SMP.unMsgId srvMsgId)
            checkConfVersions agentVersion phVer
            let ConnData {pqSupport, serviceRequestExpiresAt} = toConnData conn'
            case status of
              New | isJust (dbReplaceQId rq) -> case conn' of
                DuplexConnection cData' rqs sqs -> do
                  let dhSecret = C.dh' e2ePubKey e2ePrivKey
                      clientVersion = min agreedClientVerion phVer
                  withStore' c $ \db -> do
                    setRcvQueueConfirmedE2E db rq dhSecret clientVersion
                    setRcvQueuePrimary db connId rq
                  let rq' = (rq :: RcvQueue) {status = Confirmed, e2eDhSecret = Just dhSecret, smpClientVersion = clientVersion, primary = True, dbReplaceQueueId = Nothing}
                      conn'' = DuplexConnection cData' (updatedQs rq' rqs) sqs
                  cStats <- connectionStats c conn''
                  notify $ SWITCH QDRcv SPConfirmed cStats
                _ -> prohibited "conf: rotation not in duplex connection"
              New -> case conn' of
                -- party initiating connection
                RcvConnection {} -> do
                  case e2eEncryption of
                    -- create ratchet from sent invitation and received confirmation keys
                    Just e2eSndParams -> do
                      keys <- withStore c (`getRatchetX3dhKeys` connId)
                      processConnInfo =<< initRcvRatchet_ pqSupport keys e2eSndParams
                    -- use ratchet initialized from contact address ratchet keys during invitation
                    Nothing -> withStore' c (`getRatchet` connId) >>= \case
                      Left _ -> prohibited "conf: incorrect state"
                      Right rc -> processConnInfo (rc, pqSupport)
                  where
                    processConnInfo (rc, pqSupport') = do
                      (agentMsgBody_, rc') <- decryptConnInfo rc encConnInfo
                      case agentMsgBody_ of
                        Right agentMsgBody -> parseMessage "1" agentMsgBody >>= \case
                          AgentConnInfoReply smpQueues connInfo | isNothing serviceRequestExpiresAt -> do
                            processConf rc' connInfo SMPConfirmation {senderKey, e2ePubKey, connInfo, smpReplyQueues = L.toList smpQueues, smpClientVersion = phVer}
                            withStore' c $ \db -> updateRcvMsgHash db connId 1 (InternalRcvId 0) (C.sha256Hash agentMsgBody)
                          AgentServiceResponse payload | isJust serviceRequestExpiresAt -> dispatchServiceReply $ Right payload
                          AgentRejection reason
                            | isJust serviceRequestExpiresAt -> dispatchServiceReply $ Left $ AGENT $ A_SERVICE $ ASERejected $ safeDecodeUtf8 reason
                            | otherwise -> notify $ RJCT reason
                          _ -> prohibited "conf: unexpected message for connection kind"
                        Left _ -> prohibited "conf: decrypt error"
                      where
                        dispatchServiceReply result = do
                          found <- atomically $ TM.lookup connId (serviceRequests c) >>= \case
                            Just var -> tryPutTMVar var result
                            Nothing -> pure False
                          unless found $ notify $ ERR $ AGENT $ A_SERVICE ASENoPendingRequest
                        processConf rc' connInfo senderConf = do
                          let newConfirmation = NewConfirmation {connId, senderConf, ratchetState = rc'}
                          g <- asks random
                          confId <- withStore c $ \db -> do
                            setConnAgentVersion db connId agentVersion
                            when (pqSupport /= pqSupport') $ setConnPQSupport db connId pqSupport'
                            -- /
                            -- Starting with agent version 7 (ratchetOnConfSMPAgentVersion),
                            -- initiating party initializes ratchet on processing confirmation;
                            -- previously, it initialized ratchet on allowConnection;
                            -- this is to support decryption of messages that may be received before allowConnection
                            liftIO $ do
                              createRatchet db connId rc'
                              let RcvQueue {smpClientVersion = v, e2ePrivKey = e2ePrivKey'} = rq
                                  SMPConfirmation {smpClientVersion = v', e2ePubKey = e2ePubKey'} = senderConf
                                  dhSecret = C.dh' e2ePubKey' e2ePrivKey'
                              setRcvQueueConfirmedE2E db rq dhSecret $ min v v'
                            -- /
                            createConfirmation db g newConfirmation
                          let srvs = map qServer $ smpReplyQueues senderConf
                          notify $ CONF confId pqSupport' srvs connInfo
                -- party accepting connection
                DuplexConnection _ (rq'@RcvQueue {smpClientVersion = v'} :| _) _ | isNothing e2eEncryption -> do
                  g <- asks random
                  (agentMsgBody, pqEncryption) <- withStore c $ \db -> runExceptT $ agentRatchetDecrypt g db connId encConnInfo
                  parseMessage "2" agentMsgBody >>= \case
                    AgentConnInfo connInfo -> do
                      notify $ INFO pqSupport connInfo
                      let dhSecret = C.dh' e2ePubKey e2ePrivKey
                      withStore' c $ \db -> do
                        setRcvQueueConfirmedE2E db rq dhSecret $ min v' phVer
                        updateRcvMsgHash db connId 1 (InternalRcvId 0) (C.sha256Hash agentMsgBody)
                      case senderKey of
                        Just k -> enqueueCmd $ ICDuplexSecure rId k
                        Nothing -> do
                          notify $ CON pqEncryption
                          withStore' c $ \db -> setRcvQueueStatus db rq' Active
                    _ -> prohibited "conf: not AgentConnInfo"
                _ -> prohibited "conf: incorrect state"
              _ -> prohibited "conf: status /= new"

          initRcvRatchet_ :: PQSupport -> CR.RcvE2EPrivRatchetParams 'C.X448 -> CR.SndE2ERatchetParams 'C.X448 -> AM (CR.RatchetX448, PQSupport)
          initRcvRatchet_ pqSupport pks@(_, pk2, _) (CR.AE2ERatchetParams _ e2eSndParams@(CR.E2ERatchetParams e2eVersion _ _ _)) = do
            e2eEncryptVRange <- asks $ e2eEncryptVRange . config
            unless (e2eVersion `isCompatible` e2eEncryptVRange) $ throwE $ AGENT A_VERSION
            rcParams <- liftError cryptoError $ CR.pqX3dhRcv pks e2eSndParams
            let rcVs = CR.RatchetVersions {current = e2eVersion, maxSupported = maxVersion e2eEncryptVRange}
                rc = CR.initRcvRatchet rcVs pk2 rcParams pqSupport
            pure (rc, pqSupport)

          decryptConnInfo :: CR.RatchetX448 -> ByteString -> AM (Either C.CryptoError ByteString, CR.RatchetX448)
          decryptConnInfo rc encConnInfo = do
            g <- asks random
            (agentMsgBody_, rc', skipped) <- liftError cryptoError $ CR.rcDecrypt g rc M.empty encConnInfo
            case skipped of
              CR.SMDNoChange -> pure ()
              _ -> logWarn "conf: skipped confirmations"
            pure (agentMsgBody_, rc')

          helloMsg :: SMP.MsgId -> MsgMeta -> Connection c -> AM ()
          helloMsg srvMsgId MsgMeta {pqEncryption} conn' = do
            logServer "<--" c srv rId $ "MSG <HELLO>:" <> logSecret' (SMP.unMsgId srvMsgId)
            case status of
              Active -> prohibited "hello: active"
              _ ->
                case conn' of
                  DuplexConnection _ _ (sq@SndQueue {status = sndStatus} :| _)
                    -- `sndStatus == Active` when HELLO was previously sent, and this is the reply HELLO
                    -- this branch is executed by the accepting party in duplexHandshake mode (v2)
                    -- (was executed by initiating party in v1 that is no longer supported)
                    | sndStatus == Active -> do
                        incSMPServerStat c userId srv connCompleted
                        notify $ CON pqEncryption
                    | otherwise -> enqueueDuplexHello sq
                  _ -> pure ()
            where
              enqueueDuplexHello :: SndQueue -> AM ()
              enqueueDuplexHello sq = do
                let cData' = toConnData conn'
                void $ enqueueMessage c Nothing cData' sq SMP.MsgFlags {notification = True} HELLO

          continueSending :: SMP.MsgId -> (SMPServer, SMP.SenderId) -> Connection 'CDuplex -> AM ()
          continueSending srvMsgId addr (DuplexConnection _ _ sqs) =
            case findQ addr sqs of
              Just sq -> do
                logServer "<--" c srv rId $ "MSG <QCONT>:" <> logSecret' (SMP.unMsgId srvMsgId)
                atomically $
                  TM.lookup (qAddress sq) (smpDeliveryWorkers c)
                    >>= mapM_ (\(_, retryLock) -> tryPutTMVar retryLock ())
                notify QCONT
              Nothing -> qError "QCONT: queue address not found"

          messagesRcvd :: NonEmpty AMessageReceipt -> MsgMeta -> Connection 'CDuplex -> AM ACKd
          messagesRcvd rcpts msgMeta@MsgMeta {recipient = (rcptMsgId, _), broker = (srvMsgId, _)} _ = do
            logServer "<--" c srv rId $ "MSG <RCPT>:" <> logSecret' (SMP.unMsgId srvMsgId)
            rs <- forM rcpts $ \rcpt -> clientReceipt rcpt `catchAllErrors` \e -> notify (ERR e) $> Nothing
            case L.nonEmpty . catMaybes $ L.toList rs of
              Just rs' -> notify (RCVD msgMeta rs') $> ACKPending
              Nothing -> notifyIntegrity msgMeta >> ackDel
            where
              ackDel :: AM ACKd
              ackDel = enqueueCmd (ICAckDel rId srvMsgId $ InternalId rcptMsgId) $> ACKd
              clientReceipt :: AMessageReceipt -> AM (Maybe MsgReceipt)
              clientReceipt AMessageReceipt {agentMsgId, msgHash} = do
                let sndMsgId = InternalSndId agentMsgId
                withStore' c (\db -> getSndMsgViaRcpt db connId sndMsgId) >>= \case
                  Right SndMsg {internalId = InternalId msgId, msgType, internalHash, msgReceipt}
                    | msgType /= AM_A_MSG_ -> prohibited "receipt: not a msg" $> Nothing
                    | otherwise -> case msgReceipt of
                        Just MsgReceipt {agentMsgId = rcptId, msgRcptStatus = MROk} | rcptId /= rcptMsgId -> pure Nothing -- already notified with MROk status
                        _ -> do
                          let msgRcptStatus = if msgHash == internalHash then MROk else MRBadMsgHash
                              rcpt = MsgReceipt {agentMsgId = msgId, msgRcptStatus}
                          withStore' c $ \db -> updateSndMsgRcpt db connId sndMsgId MsgReceipt {agentMsgId = rcptMsgId, msgRcptStatus}
                          pure $ Just rcpt
                  Left (SEMsgNotFound _) -> pure Nothing
                  Left e -> throwE $ storeError e

          -- processed by queue sender
          qAddMsg :: SMP.MsgId -> NonEmpty (SMPQueueUri, Maybe SndQAddr) -> Connection 'CDuplex -> AM ()
          qAddMsg _ ((_, Nothing) :| _) _ = qError "adding queue without switching is not supported"
          qAddMsg srvMsgId ((qUri, Just addr) :| _) (DuplexConnection cData'@ConnData {connAgentVersion} rqs sqs) = do
            when (ratchetSyncSendProhibited cData') $ throwE $ AGENT (A_QUEUE "ratchet is not synchronized")
            -- the older rotation is refused on a connection to another device of the user (checkDeviceRotation)
            when (connAgentVersion < rpcAddressSMPAgentVersion) $
              whenM (withStore' c (`connIsDevice` connId)) $
                qError "QADD: a connection to a device rotates only with agent version 8"
            clientVRange <- asks $ smpClientVRange . config
            case qUri `compatibleVersion` clientVRange of
              Just qInfo@(Compatible sqInfo@SMPQueueInfo {queueAddress}) ->
                case (findQ (qAddress sqInfo) sqs, findQ addr sqs) of
                  (Just _, _) -> qError "QADD: queue address is already used in connection"
                  (_, Just sq@SndQueue {dbQueueId = DBEntityId dbQueueId}) -> do
                    let (delSqs, keepSqs) = L.partition ((Just dbQueueId ==) . dbReplaceQId) sqs
                    case L.nonEmpty keepSqs of
                      Just sqs' -> do
                        (sq_@SndQueue {sndPrivateKey}, dhPublicKey) <- lift $ newSndQueue userId connId qInfo Nothing
                        sq2 <- withStore c $ \db -> do
                          lockConnForUpdate db connId
                          liftIO $ mapM_ (deleteConnSndQueue db connId) delSqs
                          addConnSndQueue db connId (sq_ :: NewSndQueue) {primary = True, dbReplaceQueueId = Just dbQueueId}
                        logServer "<--" c srv rId $ "MSG <QADD>:" <> logSecret' (SMP.unMsgId srvMsgId) <> " " <> logSecret (senderId queueAddress)
                        swchStatus <-
                          if connAgentVersion >= rpcAddressSMPAgentVersion
                            then do
                              withStore' c $ \db -> copyPendingSndDeliveries db sq sq2
                              enqueueCommand c "" connId (Just $ qServer sq2) $ AInternalCommand $ ICQSndSecure (snd $ qAddress sq2)
                              pure SSSecuringQueue
                            else pure SSSendingQKEY
                        sq1 <- withStore' c $ \db -> setSndSwitchStatus db sq $ Just swchStatus
                        let sqs'' = updatedQs sq1 sqs' <> [sq2]
                            conn' = DuplexConnection cData' rqs sqs''
                        cStats <- connectionStats c conn'
                        notify $ SWITCH QDSnd SPStarted cStats
                        when (connAgentVersion < rpcAddressSMPAgentVersion) $ do
                          let sqInfo' = (sqInfo :: SMPQueueInfo) {queueAddress = queueAddress {dhPublicKey}}
                          void . enqueueMessages c cData' sqs SMP.noMsgFlags $ QKEY [(sqInfo', C.toPublic sndPrivateKey)]
                      _ -> qError "QADD: won't delete all snd queues in connection"
                  _ -> qError "QADD: replaced queue address is not found in connection"
              _ -> throwE $ AGENT A_VERSION

          -- processed by queue recipient
          qKeyMsg :: SMP.MsgId -> NonEmpty (SMPQueueInfo, SndPublicAuthKey) -> Connection 'CDuplex -> AM ()
          qKeyMsg srvMsgId ((qInfo, senderKey) :| _) conn'@(DuplexConnection cData' rqs _) = do
            when (ratchetSyncSendProhibited cData') $ throwE $ AGENT (A_QUEUE "ratchet is not synchronized")
            clientVRange <- asks $ smpClientVRange . config
            unless (qInfo `isCompatible` clientVRange) . throwE $ AGENT A_VERSION
            case findRQ (smpServer, senderId) rqs of
              Just rq'@RcvQueue {rcvId, e2ePrivKey = dhPrivKey, smpClientVersion = cVer, status = status'}
                | status' == New || status' == Confirmed -> do
                    checkRQSwchStatus rq RSSendingQADD
                    logServer "<--" c srv rId $ "MSG <QKEY>:" <> logSecret' (SMP.unMsgId srvMsgId) <> " " <> logSecret senderId
                    let dhSecret = C.dh' dhPublicKey dhPrivKey
                    withStore' c $ \db -> setRcvQueueConfirmedE2E db rq' dhSecret $ min cVer cVer'
                    enqueueCommand c "" connId (Just smpServer) $ AInternalCommand $ ICQSecure rcvId senderKey
                    cStats <- connectionStats c conn'
                    notify $ SWITCH QDRcv SPConfirmed cStats
                | otherwise -> qError "QKEY: queue already secured"
              _ -> qError "QKEY: queue address not found in connection"
            where
              SMPQueueInfo cVer' SMPQueueAddress {smpServer, senderId, dhPublicKey} = qInfo

          -- processed by queue sender
          -- mark queue as Secured and to start sending messages to it
          qUseMsg :: SMP.MsgId -> NonEmpty ((SMPServer, SMP.SenderId), Bool) -> Connection 'CDuplex -> AM ()
          -- NOTE: does not yet support the change of the primary status during the rotation
          qUseMsg srvMsgId ((addr, _primary) :| _) (DuplexConnection cData' rqs sqs) = do
            when (ratchetSyncSendProhibited cData') $ throwE $ AGENT (A_QUEUE "ratchet is not synchronized")
            case findQ addr sqs of
              Just sq'@SndQueue {dbReplaceQueueId = Just replaceQId} -> do
                case find ((replaceQId ==) . dbQId) sqs of
                  Just sq1 -> do
                    checkSQSwchStatus sq1 SSSendingQKEY
                    logServer "<--" c srv rId $ "MSG <QUSE>:" <> logSecret' (SMP.unMsgId srvMsgId) <> " " <> logSecret (snd addr)
                    withStore' c $ \db -> setSndQueueStatus db sq' Secured
                    let sq'' = (sq' :: SndQueue) {status = Secured}
                    -- sending QTEST to the new queue only, the old one will be removed if sent successfully
                    void $ enqueueMessages c cData' [sq''] SMP.noMsgFlags $ QTEST [addr]
                    sq1' <- withStore' c $ \db -> setSndSwitchStatus db sq1 $ Just SSSendingQTEST
                    let sqs' = updatedQs sq1' sqs
                        conn' = DuplexConnection cData' rqs sqs'
                    cStats <- connectionStats c conn'
                    notify $ SWITCH QDSnd SPSecured cStats
                  _ -> qError "QUSE: switching SndQueue not found in connection"
              _ -> qError "QUSE: switched queue address not found in connection"

          -- processed by queue recipient
          qEndMsg :: SMP.MsgId -> NonEmpty SndQAddr -> Connection 'CDuplex -> AM ()
          qEndMsg srvMsgId addrs (DuplexConnection cData'@ConnData {enableNtfs} rqs sqs) =
            case L.partition isRemoved rqs of
              (removed@(_ : _), keptRq : keptRqs) -> do
                logServer "<--" c srv rId $ "MSG <QEND>:" <> logSecret' (SMP.unMsgId srvMsgId)
                let completed = any ((Just RSReceivedQEND ==) . rcvSwchStatus) removed
                if isRemoved rq
                  then mapM_ (deleteRcvQueueAsync c) removed
                  else withStore' c $ \db -> forM_ removed $ \rq' -> setRcvSwitchStatus db rq' $ Just RSReceivedQEND
                unless completed $ do
                  when enableNtfs $ do
                    ns <- asks ntfSupervisor
                    liftIO $ sendNtfSubCommand ns (NSCCreate, [connId])
                  let conn' = DuplexConnection cData' (keptRq :| keptRqs) sqs
                  cStats <- connectionStats c conn'
                  notify $ SWITCH QDRcv SPCompleted cStats
              _ -> pure ()
            where
              isRemoved rq' = any (`sameQAddress` sndAddress rq') addrs

          qError :: String -> AM a
          qError = throwE . AGENT . A_QUEUE

          ereadyMsg :: CR.RatchetX448 -> Connection 'CDuplex -> AM ()
          ereadyMsg rcPrev (DuplexConnection cData'@ConnData {lastExternalSndId} _ sqs) = do
            let CR.Ratchet {rcSnd} = rcPrev
            -- if ratchet was initialized as receiving, it means EREADY wasn't sent on key negotiation
            when (isNothing rcSnd) . void $
              enqueueMessages' c cData' sqs SMP.MsgFlags {notification = True} (EREADY lastExternalSndId)

          smpInvitation :: SMP.MsgId -> Connection c -> ConnectionRequestUri 'CMInvitation -> ConnInfo -> AM ()
          smpInvitation srvMsgId conn' connReq@(CRInvitationUri crData (CR.E2ERatchetParamsUri _ k1 k2 kem_)) cInfo = do
            logServer "<--" c srv rId $ "MSG <KEY>:" <> logSecret' (SMP.unMsgId srvMsgId)
            case conn' of
              ContactConnection _ RcvQueue {sndId} -> do
                -- show connection request even if invitaion via contact address is not compatible.
                invId <- storeInvitation (CRInvitation connReq) cInfo False
                let srvs = L.map qServer $ crSmpQueues crData
                notify $ REQ invId PQSupportOn srvs cInfo (CRBRequest $ requestCode k1 k2 kem_ sndId) False
              _ -> prohibited "inv: sent to message conn"

          storeInvitation :: ContactRequest -> ConnInfo -> Bool -> AM InvitationId
          storeInvitation connReq recipientConnInfo serviceRequest = do
            g <- asks random
            let newInv = NewInvitation {contactConnId = connId, connReq, recipientConnInfo, serviceRequest}
            withStore c $ \db -> createInvitation db g newInv

          smpContactRequest :: SMP.MsgId -> Connection c -> VersionSMPA -> CR.SndE2ERatchetParams 'C.X448 -> RatchetKeyId -> ByteString -> VersionSMPC -> AM ()
          smpContactRequest srvMsgId conn' agentVersion e2eSndParams ratchetKeyId encConnInfo phVer = do
            logServer "<--" c srv rId $ "MSG <KEY>:" <> logSecret' (SMP.unMsgId srvMsgId)
            case conn' of
              ContactConnection {} -> do
                checkConfVersions agentVersion phVer
                let ConnData {pqSupport} = toConnData conn'
                unlessM duplicateRequest $
                  withStore' c (\db -> getAddressRatchetKeys db connId ratchetKeyId) >>= \case
                    Right (pk1, pk2, pKem) -> do
                      (rc, connPQSupport) <- initRcvRatchet_ pqSupport (pk1, pk2, pKem) e2eSndParams
                      (agentMsgBody_, ratchetState) <- decryptConnInfo rc encConnInfo
                      case agentMsgBody_ of
                        Right agentMsgBody -> do
                          let mkDR replyQueue = DRInvitation {ratchetState, replyQueue, agentVersion, pqSupport = connPQSupport}
                          parseMessage "3" agentMsgBody >>= \case
                            AgentConnInfoReply (replyQueue :| _) cInfo -> do
                              invId <- storeInvitation (CRInvitationDR $ mkDR replyQueue) cInfo False
                              notify $ REQ invId PQSupportOn (qServer replyQueue :| []) cInfo (CRBRatchet $ ratchetVerifyCodes ratchetState) True
                            AgentServiceRequest (replyQueue :| _) sig_ payload ->
                              case verifyServiceReq rc payload sig_ of
                                Left err -> logError ("service request: " <> T.pack err) >> notify (ERR $ AGENT $ A_SERVICE ASEBadSignature)
                                Right key_ -> do
                                  invId <- storeInvitation (CRInvitationDR $ mkDR replyQueue) payload True
                                  notify $ SREQ invId key_ payload
                            _ -> prohibited "addr inv: not a contact request"
                        Left _ -> prohibited "addr inv: decrypt error"
                    Left _ -> prohibited "addr inv: unknown ratchetKeyId"
              _ -> prohibited "inv: sent to message conn"
            where
              duplicateRequest = case e2eSndParams of
                CR.AE2ERatchetParams _ (CR.E2ERatchetParams _ k1 k2 _) -> do
                  let rkHash = C.sha256Hash $ C.pubKeyBytes k1 <> C.pubKeyBytes k2
                  withStore' c $ \db -> do
                    exists <- checkRatchetKeyHashExists db connId rkHash
                    unless exists $ addProcessedRatchetKeyHash db connId rkHash
                    pure exists

          qDuplex :: Connection c -> String -> (Connection 'CDuplex -> AM a) -> AM a
          qDuplex conn' name action = case conn' of
            DuplexConnection {} -> action conn'
            _ -> qError $ name <> ": message must be sent to duplex connection"

          newRatchetKey :: CR.RcvE2ERatchetParams 'C.X448 -> ByteString -> Connection 'CDuplex -> AM ()
          newRatchetKey e2eOtherPartyParams@(CR.E2ERatchetParams e2eVersion k1Rcv k2Rcv _) info conn'@(DuplexConnection cData'@ConnData {lastExternalSndId, pqSupport} _ sqs) =
            unlessM ratchetExists $ do
              AgentConfig {e2eEncryptVRange} <- asks config
              unless (e2eVersion `isCompatible` e2eEncryptVRange) (throwE $ AGENT A_VERSION)
              keys_ <- getSendRatchetKeys
              let rcVs = CR.RatchetVersions {current = e2eVersion, maxSupported = maxVersion e2eEncryptVRange}
              case keys_ of
                Just (keys, replyKey_) -> initRatchet rcVs keys replyKey_ >> notifyAgreed
                Nothing -> withStore' c $ \db -> addProcessedRatchetKeyHash db connId rkHashRcv
            where
              rkHashRcv = rkHash k1Rcv k2Rcv
              rkHash k1 k2 = C.sha256Hash $ C.pubKeyBytes k1 <> C.pubKeyBytes k2
              answeredKeyHash_ = case smpDecode info of
                Right (AgentRatchetInfo RatchetInfo {answeredKeyHash}) -> answeredKeyHash
                _ -> Nothing
              ratchetExists :: AM Bool
              ratchetExists = withStore' c $ \db -> do
                exists <- checkRatchetKeyHashExists db connId rkHashRcv
                pure exists
              getSendRatchetKeys :: AM (Maybe (CR.RcvE2EPrivRatchetParams 'C.X448, Maybe (CR.RcvE2ERatchetParams 'C.X448)))
              getSendRatchetKeys = getRatchetSyncState >>= \rss' -> case (rss', answeredKeyHash_) of
                (RSStarted, Nothing) -> Just . (,Nothing) <$> withStore c (`getRatchetX3dhKeys` connId) -- initiating client
                (RSStarted, Just h) -> fmap (,Nothing) . answeredKeys h <$> withStore c (`getRatchetX3dhKeys` connId)
                (_, Nothing) -> Just <$> sendReplyKey -- receiving client
                (RSAgreed, Just _) -> do
                  withStore' c $ \db -> addProcessedRatchetKeyHash db connId rkHashRcv >> setConnRatchetSync db connId RSRequired
                  notifyRatchetSyncError
                  -- can communicate for other client to reset to RSRequired
                  -- - need to add new AgentMsgEnvelope, AgentMessage, AgentMessageType
                  -- - need to deduplicate on receiving side
                  throwE $ AGENT (A_CRYPTO RATCHET_SYNC)
                (_, Just _) -> pure Nothing
                where
                  answeredKeys h keys@(pk1, pk2, _)
                    | rkHash (C.publicKey pk1) (C.publicKey pk2) == h = Just keys
                    | otherwise = Nothing
                  sendReplyKey = do
                    g <- asks random
                    (pks, e2eParams) <- liftIO $ CR.generateRcvE2EParams g e2eVersion pqSupport
                    pure (pks, Just e2eParams)
                  notifyRatchetSyncError = do
                    let cData'' = cData' {ratchetSyncState = RSRequired} :: ConnData
                        conn'' = updateConnection cData'' conn'
                    cStats <- connectionStats c conn''
                    notify $ RSYNC RSRequired (Just RATCHET_SYNC) cStats
              notifyAgreed :: AM ()
              notifyAgreed = do
                let cData'' = cData' {ratchetSyncState = RSAgreed} :: ConnData
                    conn'' = updateConnection cData'' conn'
                cStats <- connectionStats c conn''
                notify $ RSYNC RSAgreed Nothing cStats
              recreateRatchet :: Maybe (CR.RcvE2ERatchetParams 'C.X448) -> Maybe AMessage -> CR.Ratchet 'C.X448 -> AM ()
              recreateRatchet replyKey_ eready_ rc = do
                cfg@AgentConfig {smpAgentVRange} <- asks config
                (msgId_, r_) <- withStore c $ \db -> runExceptT $ do
                  msgId_ <- forM replyKey_ $ \e2eParams -> storeRatchetKey db (L.head sqs) (maxVersion smpAgentVRange) e2eParams (Just rkHashRcv)
                  liftIO $ do
                    addProcessedRatchetKeyHash db connId rkHashRcv
                    setConnRatchetSync db connId RSAgreed
                    deleteRatchet db connId
                    createRatchet db connId rc
                  r_ <- forM eready_ $ \msg -> liftIO $ storeSentMsg db cfg IM.empty (Right (Right (cData', sqs), Nothing, SMP.MsgFlags {notification = True}, vrValue msg)) >>= either E.throwIO pure . snd
                  pure (msgId_, r_)
                forM_ msgId_ $ lift . enqueueRatchetKeyMsgs c cData' sqs
                forM_ r_ $ \r -> lift $ do
                  r' <- submitSentMsg c r
                  enqueueSavedMessageB c $ mapMaybe snd $ rights [r']
              -- compare public keys `k1` in AgentRatchetKey messages sent by self and other party
              -- to determine ratchet initilization ordering
              initRatchet :: CR.RatchetVersions -> CR.RcvE2EPrivRatchetParams 'C.X448 -> Maybe (CR.RcvE2ERatchetParams 'C.X448) -> AM ()
              initRatchet rcVs (pk1, pk2, pKem) replyKey_
                | rkHash (C.publicKey pk1) (C.publicKey pk2) <= rkHashRcv = do
                    rcParams <- liftError cryptoError $ CR.pqX3dhRcv (pk1, pk2, pKem) e2eOtherPartyParams
                    recreateRatchet replyKey_ Nothing $ CR.initRcvRatchet rcVs pk2 rcParams pqSupport
                | otherwise = do
                    (_, rcDHRs) <- atomically . C.generateKeyPair =<< asks random
                    rcParams <- liftEitherWith cryptoError $ CR.pqX3dhSnd (pk1, pk2, CR.APRKP CR.SRKSProposed <$> pKem) e2eOtherPartyParams
                    recreateRatchet replyKey_ (Just $ EREADY lastExternalSndId) $ CR.initSndRatchet rcVs k2Rcv rcDHRs rcParams

          checkMsgIntegrity :: PrevExternalSndId -> ExternalSndId -> PrevRcvMsgHash -> ByteString -> MsgIntegrity
          checkMsgIntegrity prevExtSndId extSndId internalPrevMsgHash receivedPrevMsgHash
            | extSndId == prevExtSndId + 1 && internalPrevMsgHash == receivedPrevMsgHash = MsgOk
            | extSndId < prevExtSndId = MsgError $ MsgBadId extSndId
            | extSndId == prevExtSndId = MsgError MsgDuplicate -- ? deduplicate
            | extSndId > prevExtSndId + 1 = MsgError $ MsgSkipped (prevExtSndId + 1) (extSndId - 1)
            | internalPrevMsgHash /= receivedPrevMsgHash = MsgError MsgBadHash
            | otherwise = MsgError MsgDuplicate -- this case is not possible

checkRQSwchStatus :: RcvQueue -> RcvSwitchStatus -> AM ()
checkRQSwchStatus rq@RcvQueue {rcvSwchStatus} expected =
  unless (rcvSwchStatus == Just expected) $ switchStatusError rq expected rcvSwchStatus
{-# INLINE checkRQSwchStatus #-}

checkSQSwchStatus :: SndQueue -> SndSwitchStatus -> AM ()
checkSQSwchStatus sq@SndQueue {sndSwchStatus} expected =
  unless (sndSwchStatus == Just expected) $ switchStatusError sq expected sndSwchStatus
{-# INLINE checkSQSwchStatus #-}

switchStatusError :: (SMPQueueRec q, Show a) => q -> a -> Maybe a -> AM ()
switchStatusError q expected actual =
  throwE . INTERNAL $
    ("unexpected switch status, queueId=" <> show (queueId q))
      <> (", expected=" <> show expected)
      <> (", actual=" <> show actual)

-- used only in background
connectReplyQueues :: AgentClient -> AsyncCmdId -> ConnData -> ConnInfo -> Maybe SndQueue -> NonEmpty SMPQueueInfo -> AM ()
connectReplyQueues c cmdId cData@ConnData {userId, connId} ownConnInfo sq_ (qInfo :| _) = do
  clientVRange <- asks $ smpClientVRange . config
  case qInfo `proveCompatible` clientVRange of
    Nothing -> throwE $ AGENT A_VERSION
    Just qInfo' -> do
      -- in case of SKEY retry the connection is already duplex
      sq' <- maybe upgradeConn pure sq_
      void $ agentSecureSndQueue c NRMBackground cData sq'
      enqueueConfirmation c cmdId cData sq' ownConnInfo Nothing
      where
        upgradeConn = do
          (sq, _) <- lift $ newSndQueue userId connId qInfo' Nothing
          withStore c $ \db -> upgradeRcvConnToDuplex db connId sq

secureConfirmQueueAsync :: AgentClient -> AsyncCmdId -> ConnData -> Maybe RcvQueue -> SndQueue -> SMPServerWithAuth -> ConnInfo -> Maybe (CR.SndE2ERatchetParams 'C.X448) -> SubscriptionMode -> AM SndQueueSecured
secureConfirmQueueAsync c cmdId cData rq_ sq srv connInfo e2eEncryption_ subMode = do
  sqSecured <- agentSecureSndQueue c NRMBackground cData sq
  qInfo <- mkAgentConfirmation c NRMBackground cData rq_ sq srv connInfo subMode
  storeConfirmation c (Just cmdId) cData sq e2eEncryption_ qInfo
  lift $ submitPendingMsg c sq
  pure sqSecured

secureConfirmQueue :: AgentClient -> NetworkRequestMode -> ConnData -> Maybe RcvQueue -> SndQueue -> SMPServerWithAuth -> ConnInfo -> Maybe (CR.SndE2ERatchetParams 'C.X448) -> SubscriptionMode -> AM SndQueueSecured
secureConfirmQueue c nm cData@ConnData {connId, connAgentVersion, pqSupport} rq_ sq srv connInfo e2eEncryption_ subMode = do
  sqSecured <- agentSecureSndQueue c nm cData sq
  qInfo <- mkAgentConfirmation c nm cData rq_ sq srv connInfo subMode
  msg <- mkConfirmation qInfo
  void $ sendConfirmation c nm sq msg
  withStore' c $ \db -> setSndQueueStatus db sq Confirmed
  pure sqSecured
  where
    mkConfirmation :: AgentMessage -> AM MsgBody
    mkConfirmation aMessage = do
      currentE2EVersion <- asks $ maxVersion . e2eEncryptVRange . config
      withStore c $ \db -> runExceptT $ do
        let agentMsgBody = smpEncode aMessage
        (_, internalSndId, _) <- ExceptT $ updateSndIds db connId
        liftIO $ updateSndMsgHash db connId internalSndId (C.sha256Hash agentMsgBody)
        let pqEnc = CR.pqSupportToEnc pqSupport
        (encConnInfo, _) <- agentRatchetEncrypt db cData agentMsgBody e2eEncConnInfoLength (Just pqEnc) currentE2EVersion
        pure . smpEncode $ AgentConfirmation {agentVersion = connAgentVersion, e2eEncryption_, encConnInfo}

agentSecureSndQueue :: AgentClient -> NetworkRequestMode -> ConnData -> SndQueue -> AM SndQueueSecured
agentSecureSndQueue c nm ConnData {connAgentVersion} sq@SndQueue {queueMode, status}
  | sndSecure && status == New = do
      secureSndQueue c nm sq
      withStore' c $ \db -> setSndQueueStatus db sq Secured
      pure initiatorRatchetOnConf
  -- on repeat JOIN processing (e.g. previous attempt to create reply queue failed)
  | sndSecure && status == Secured = pure initiatorRatchetOnConf
  | otherwise = pure False
  where
    sndSecure = senderCanSecure queueMode
    initiatorRatchetOnConf = connAgentVersion >= ratchetOnConfSMPAgentVersion

mkAgentConfirmation :: AgentClient -> NetworkRequestMode -> ConnData -> Maybe RcvQueue -> SndQueue -> SMPServerWithAuth -> ConnInfo -> SubscriptionMode -> AM AgentMessage
mkAgentConfirmation c nm cData rq_ sq srv connInfo subMode = do
  qInfo <- case rq_ of
    Nothing -> createReplyQueue c nm cData sq subMode srv
    Just rq@RcvQueue {smpClientVersion = v} -> pure $ SMPQueueInfo v $ rcvSMPQueueAddress rq
  pure $ AgentConnInfoReply (qInfo :| []) connInfo

enqueueConfirmation :: AgentClient -> AsyncCmdId -> ConnData -> SndQueue -> ConnInfo -> Maybe (CR.SndE2ERatchetParams 'C.X448) -> AM ()
enqueueConfirmation c cmdId cData sq connInfo e2eEncryption_ = do
  storeConfirmation c (Just cmdId) cData sq e2eEncryption_ $ AgentConnInfo connInfo
  lift $ submitPendingMsg c sq

storeConfirmation :: AgentClient -> Maybe AsyncCmdId -> ConnData -> SndQueue -> Maybe (CR.SndE2ERatchetParams 'C.X448) -> AgentMessage -> AM ()
storeConfirmation c cmdId_ cData@ConnData {connId, pqSupport, connAgentVersion = v} sq e2eEncryption_ agentMsg = do
  currentE2EVersion <- asks $ maxVersion . e2eEncryptVRange . config
  withStore c $ \db -> runExceptT $ do
    internalTs <- liftIO getCurrentTime
    (internalId, internalSndId, prevMsgHash) <- ExceptT $ updateSndIds db connId
    let agentMsgStr = smpEncode agentMsg
        internalHash = C.sha256Hash agentMsgStr
        pqEnc = CR.pqSupportToEnc pqSupport
    (encConnInfo, pqEncryption) <- agentRatchetEncrypt db cData agentMsgStr e2eEncConnInfoLength (Just pqEnc) currentE2EVersion
    let msgBody = smpEncode $ AgentConfirmation {agentVersion = v, e2eEncryption_, encConnInfo}
        msgType = agentMessageType agentMsg
        msgData = SndMsgData {internalId, internalSndId, internalTs, msgType, msgBody, pqEncryption, msgFlags = SMP.MsgFlags {notification = True}, internalHash, prevMsgHash, sndMsgPrepData_ = Nothing}
    liftIO $ createSndMsg db connId msgData
    liftIO $ createSndMsgDelivery db sq internalId
    liftIO $ mapM_ (deleteCommand db) cmdId_

enqueueRatchetKeyMsgs :: AgentClient -> ConnData -> NonEmpty SndQueue -> InternalId -> AM' ()
enqueueRatchetKeyMsgs c cData (sq :| sqs) (InternalId msgId) = do
  submitPendingMsg c sq
  mapM_ (enqueueSavedMessage c msgId) $ filter (isActiveSndQ cData) sqs

storeRatchetKey :: DB.Connection -> SndQueue -> VersionSMPA -> CR.RcvE2ERatchetParams 'C.X448 -> Maybe ByteString -> ExceptT StoreError IO InternalId
storeRatchetKey db sq@SndQueue {connId} agentVersion e2eEncryption answeredKeyHash_ = do
  internalTs <- liftIO getCurrentTime
  (internalId, internalSndId, prevMsgHash) <- ExceptT $ updateSndIds db connId
  let agentMsg = AgentRatchetInfo RatchetInfo {answeredKeyHash = answeredKeyHash_}
      agentMsgStr = smpEncode agentMsg
      internalHash = C.sha256Hash agentMsgStr
  let msgBody = smpEncode $ AgentRatchetKey {agentVersion, e2eEncryption, info = agentMsgStr}
      msgType = agentMessageType agentMsg
      -- this message is e2e encrypted with queue key, not with double ratchet
      msgData = SndMsgData {internalId, internalSndId, internalTs, msgType, msgBody, pqEncryption = PQEncOff, msgFlags = SMP.MsgFlags {notification = True}, internalHash, prevMsgHash, sndMsgPrepData_ = Nothing}
  liftIO $ createSndMsg db connId msgData
  liftIO $ createSndMsgDelivery db sq internalId
  pure internalId

-- encoded AgentMessage -> encoded EncAgentMessage
agentRatchetEncrypt :: DB.Connection -> ConnData -> ByteString -> (PQSupport -> Int) -> Maybe PQEncryption -> CR.VersionE2E -> ExceptT StoreError IO (ByteString, PQEncryption)
agentRatchetEncrypt db cData msg getPaddedLen pqEnc_ currentE2EVersion = do
  (mek, paddedLen, pqEnc) <- agentRatchetEncryptHeader db cData getPaddedLen pqEnc_ currentE2EVersion
  encMsg <- withExceptT (SEAgentError . cryptoError) $ CR.rcEncryptMsg mek paddedLen msg
  pure (encMsg, pqEnc)

agentRatchetEncryptHeader :: DB.Connection -> ConnData -> (PQSupport -> Int) -> Maybe PQEncryption -> CR.VersionE2E -> ExceptT StoreError IO (CR.MsgEncryptKeyX448, Int, PQEncryption)
agentRatchetEncryptHeader db ConnData {connId, pqSupport} getPaddedLen pqEnc_ currentE2EVersion = do
  rc <- ExceptT $ getRatchetForUpdate db connId
  let paddedLen = getPaddedLen pqSupport
  (mek, rc') <- withExceptT (SEAgentError . cryptoError) $ CR.rcEncryptHeader rc pqEnc_ currentE2EVersion
  liftIO $ updateRatchet db connId rc' CR.SMDNoChange
  pure (mek, paddedLen, CR.rcSndKEM rc')

-- encoded EncAgentMessage -> encoded AgentMessage
agentRatchetDecrypt :: TVar ChaChaDRG -> DB.Connection -> ConnId -> ByteString -> ExceptT StoreError IO (ByteString, PQEncryption)
agentRatchetDecrypt g db connId encAgentMsg = do
  rc <- ExceptT $ getRatchetForUpdate db connId
  agentRatchetDecrypt' g db connId rc encAgentMsg

agentRatchetDecrypt' :: TVar ChaChaDRG -> DB.Connection -> ConnId -> CR.RatchetX448 -> ByteString -> ExceptT StoreError IO (ByteString, PQEncryption)
agentRatchetDecrypt' g db connId rc encAgentMsg = do
  skipped <- liftIO $ getSkippedMsgKeys db connId CR.maxSkippedMsgKeys
  (agentMsgBody_, rc', skippedDiff) <- withExceptT (SEAgentError . cryptoError) $ CR.rcDecrypt g rc skipped encAgentMsg
  agentMsgBody <- liftEither $ first (SEAgentError . cryptoError) agentMsgBody_
  liftIO $ updateRatchet db connId rc' skippedDiff
  pure (agentMsgBody, CR.rcRcvKEM rc')

newSndQueue :: UserId -> ConnId -> Compatible SMPQueueInfo -> Maybe (C.APrivateAuthKey) -> AM' (NewSndQueue, C.PublicKeyX25519)
newSndQueue userId connId (Compatible (SMPQueueInfo smpClientVersion SMPQueueAddress {smpServer, senderId, queueMode, dhPublicKey = rcvE2ePubDhKey})) sndKey_ = do
  C.AuthAlg a <- asks $ sndAuthAlg . config
  g <- asks random
  sndPrivateKey <- maybe (atomically $ C.generatePrivateAuthKey a g) pure sndKey_
  (e2ePubKey, e2ePrivKey) <- atomically $ C.generateKeyPair g
  let sq =
        SndQueue
          { userId,
            connId,
            server = smpServer,
            sndId = senderId,
            queueMode,
            sndPrivateKey,
            e2eDhSecret = C.dh' rcvE2ePubDhKey e2ePrivKey,
            e2ePubKey = Just e2ePubKey,
            -- setting status to Secured prevents SKEY when queue was already secured with LKEY
            status = if isJust sndKey_ then Secured else New,
            dbQueueId = DBNewEntity,
            primary = True,
            dbReplaceQueueId = Nothing,
            sndSwchStatus = Nothing,
            smpClientVersion
          }
  pure (sq, e2ePubKey)

$(pure [])

instance FromJSON a => FromJSON (DatabaseDiff a) where
  parseJSON = $(JQ.mkParseJSON defaultJSON ''DatabaseDiff)

instance ToJSON a => ToJSON (DatabaseDiff a) where
  toEncoding = $(JQ.mkToEncoding defaultJSON ''DatabaseDiff)
  toJSON = $(JQ.mkToJSON defaultJSON ''DatabaseDiff)
