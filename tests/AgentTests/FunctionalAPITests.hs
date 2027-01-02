{-# LANGUAGE BangPatterns #-}
{-# LANGUAGE CPP #-}
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE GADTs #-}
{-# LANGUAGE InstanceSigs #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE NamedFieldPuns #-}
{-# LANGUAGE NumericUnderscores #-}
{-# LANGUAGE OverloadedLists #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE PatternSynonyms #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TupleSections #-}
{-# LANGUAGE TypeApplications #-}
{-# OPTIONS_GHC -Wno-orphans #-}

module AgentTests.FunctionalAPITests
  ( functionalAPITests,
    functionalAPITimingTests,
    testServerMatrix2,
    withAgentClientsCfg2,
    withAgentClientsCfgServers2,
    getSMPAgentClient',
    withAgent,
    withAgentClients2,
    withAgentClients3,
    makeConnection,
    exchangeGreetings,
    switchComplete,
    fastSwitchComplete,
    createConnection,
    joinConnection,
    sendMessage,
    runRight,
    runRight_,
    inAnyOrder,
    get,
    get',
    rfGet,
    sfGet,
    nGet,
    pGet,
    getInAnyOrder,
    withUP,
    (##>),
    (=##>),
    pattern CON,
    pattern CONF,
    pattern INFO,
    pattern REQ,
    pattern Msg,
    pattern Msg',
    pattern SENT,
    agentCfgVPrevPQ,
    agentCfgV7,
    testServerInformation,
#if defined(dbPostgres)
    workItemReadTests,
    connectionDeletionTests,
#endif
  )
where

import AgentTests.ConnectionRequestTests (connReqData, queueAddr, testE2ERatchetParams12)
import AgentTests.EqInstances ()
import Control.Concurrent (forkIO, killThread, threadDelay)
import Control.Monad
import qualified Network.Socket as N
import qualified Network.Socket.ByteString as NB
import Control.Monad.Except
import Control.Monad.Reader
import Crypto.Error (throwCryptoError)
import qualified Crypto.PubKey.Curve25519 as X25519
import Data.Bifunctor (first)
import qualified Data.ByteString.Base64 as B64
import Data.ByteString.Char8 (ByteString)
import qualified Data.ByteString.Char8 as B
import Data.Either (isRight, partitionEithers)
import Data.Int (Int64)
import Data.List (find, isInfixOf, isPrefixOf, isSuffixOf, sortOn)
import Data.List.NonEmpty (NonEmpty (..))
import qualified Data.Map as M
import Data.Maybe (isJust, isNothing)
import qualified Data.Set as S
import qualified Data.Text as T
import Data.Text.Encoding (decodeLatin1)
import qualified Data.Text.IO as T
import Data.Time.Clock (diffUTCTime, getCurrentTime)
import Data.Time.Clock.System (SystemTime (..), getSystemTime)
import Data.Tuple (swap)
import Data.Type.Equality (testEquality, (:~:) (Refl))
import Data.Word (Word16)
import GHC.Stack (withFrozenCallStack)
import SMPAgentClient
import SMPClient
import Simplex.Messaging.Agent hiding (acceptContact, createConnection, deleteConnection, deleteConnections, getConnShortLink, joinConnection, sendMessage, setConnShortLink, subscribeConnection, suspendConnection)
import qualified Simplex.Messaging.Agent as A
import Simplex.Messaging.Agent.Client (AgentOpState (..), ProtocolTestFailure (..), ProtocolTestStep (..), ServerQueueInfo (..), UserNetworkInfo (..), UserNetworkType (..), sendAgentMessage, waitForUserNetwork)
import Simplex.Messaging.Agent.Env.SQLite (AgentConfig (..), Env (..), InitialAgentServers (..), createAgentStore)
import Simplex.Messaging.Agent.Protocol hiding (CON, CONF, INFO, REQ, SENT)
import qualified Simplex.Messaging.Agent.Protocol as A
import Simplex.Messaging.Agent.Store (Connection' (..), SomeConn' (..), StoredRcvQueue (..), StoredSndQueue (..))
import Simplex.Messaging.Agent.Store.AgentStore (deleteRatchetKeyHashesExpired, deleteSndMsgsExpired, getConn, getConnIds, getRatchetX3dhKeys)
import Simplex.Messaging.Agent.Store.Common (DBStore (..), withTransaction)
import Simplex.Messaging.Agent.Store.Interface
import qualified Simplex.Messaging.Agent.Store.DB as DB
import Simplex.Messaging.Agent.Store.Shared (MigrationConfig (..), MigrationConfirmation (..), MigrationError (..))
import Simplex.Messaging.Client (pattern NRMInteractive, NetworkConfig (..), NetworkTimeout (..), ProtocolClientConfig (..), TransportSessionMode (..), defaultClientConfig, defaultSMPClientConfig, getProtocolClient, sendSMPMessage)
import qualified Simplex.Messaging.Crypto as C
import Simplex.Messaging.Crypto.File (CryptoFile (..))
import Simplex.Messaging.Crypto.Ratchet (InitialKeys (..), PQEncryption (..), PQSupport (..), pattern IKPQOff, pattern IKPQOn, pattern PQEncOff, pattern PQEncOn, pattern PQSupportOff, pattern PQSupportOn)
import qualified Simplex.Messaging.Crypto.Ratchet as CR
import Simplex.Messaging.Encoding
import Simplex.Messaging.Encoding.String
import Simplex.Messaging.Protocol (BasicAuth, ErrorType (..), MsgBody, NetworkError (..), ProtocolServer (..), SubscriptionMode (..), supportedSMPClientVRange)
import qualified Simplex.Messaging.Protocol as SMP
import Simplex.Messaging.Protocol.Types
import Simplex.Messaging.Server.Env.STM (AStoreType (..), ServerConfig (..), ServerStoreCfg (..), StorePaths (..))
import Simplex.Messaging.Server.Expiration
import Simplex.Messaging.Server.Information (ServerPublicInfo (..))
import Simplex.Messaging.Server.MsgStore.Types (SMSType (..), SQSType (..))
import Simplex.Messaging.Server.QueueStore.QueueInfo
import Simplex.Messaging.Server.StoreLog (StoreLogRecord (..))
import Simplex.Messaging.Transport (ASrvTransport, SMPVersion, VersionSMP, currentServerSMPRelayVersion, minClientSMPRelayVersion, minServerSMPRelayVersion, alpnSupportedSMPHandshakes)
import Simplex.Messaging.Transport.Server (TransportServerConfig (..))
import Simplex.Messaging.Util (bshow, diffToMicroseconds)
import Simplex.Messaging.Version (VersionRange (..))
import qualified Simplex.Messaging.Version as V
import Simplex.Messaging.Version.Internal (Version (..))
import System.Directory (copyFile, removeFile, renameFile)
import System.FilePath ((</>))
import Test.Hspec hiding (fit, it)
import UnliftIO
import Util
import XFTPClient (testXFTPServer, withXFTPServerThreadOn)

#if defined(dbPostgres)
import Database.PostgreSQL.Simple (Only (..), Query)
import Fixtures
import Simplex.Messaging.Agent.Client (withStoreIsolation', withWork, withWorkItems)
import Simplex.Messaging.Agent.Env.SQLite (AM)
import Simplex.Messaging.Agent.Store (AgentCommand (AClientCommand), InternalId (..), RcvQueue, RcvQueueSub (..), ServiceAssoc)
import Simplex.Messaging.Agent.Store.AgentStore (createCommand, createNtfSubscription, createServer, createSndFile, deleteClientService, deleteConn, deleteSndMsgDelivery, getNextNtfSubNTFActions, getNextNtfSubSMPActions, getNextSndFileToPrepare, getPendingServerCommand, getSubscriptionService, getUserServerRcvQueueSubs, removeRcvServiceAssocs, setRcvServiceAssocs, startPreparedSndFile)
import Simplex.Messaging.Agent.Store.Common (IsolationLevel (..))
import Simplex.Messaging.Agent.Store.Entity (DBEntityId' (..))
import Simplex.Messaging.Notifications.Types (NtfAgentSubStatus (NASNew), NtfSubAction (NSANtf, NSASMP), NtfSubNTFAction (NSACreate), NtfSubSMPAction (NSASmpKey), newNtfSubscription)
#else
import Simplex.Messaging.Agent.Client (setUserDevicesListWait, userDevicesFenceOpen)
import Simplex.Messaging.Agent.Client (userDevicesFenceOpenForget)
import Simplex.Messaging.Agent.Client (fenceSend, leaseFenceOpen)
import Simplex.Messaging.Agent.Store.AgentStore (markDeviceRcvLost)
import Simplex.Messaging.Agent.Lease.Clock (FenceConfig (..))
import Simplex.Messaging.Agent.Lease.Protocol (DeviceMsg (..), Epoch (..), LeaseMsg (..), grantPartSize, noEpoch, reportMarker)
import Simplex.Messaging.Agent.Store.SQLite.Lease (ConnLease (..), connHasRatchet, LeaseGrantState (..), LeaseLogEntry (..), LeaseLogEvent (..), getConnLease, getConnReportPending, getConnSendDirty, getDevicesRcvAuth, getLastInternalId, getLeaseGrantState, getLeaseLog, getLeaseNotice, getLeaseRequestProbes, getLeaseRequestsSent, getPendingSndMsgs, getDevicesRcvLost, getUserDevicesRcvRestored, getUserForcedEpochs, markLeaseStoreRestored, setConnHolds, setConnLease, setDeviceRcvLost, setLeaseNotice)
import Simplex.Messaging.Agent.Store.SQLite.Snapshot (ConnSnapshot (ConnSnapshot), SnapTable (SnapTable), exportConnSnapshot)
import Database.SQLite.Simple (Only (..))
import Data.String (fromString)
import Simplex.Messaging.Transport.Client (abortSocket, leasedSendEnd, leasedSendStart, newLeasedSends, setSocketUserTimeout)
import System.IO.Error (isResourceVanishedError)
#endif
#if defined(dbServerPostgres)
import qualified Database.PostgreSQL.Simple as PSQL
import qualified Simplex.Messaging.Agent.Store.Postgres as Postgres
import qualified Simplex.Messaging.Agent.Store.Postgres.Common as Postgres
import Simplex.Messaging.Server.MsgStore.Postgres (PostgresQueue)
import Simplex.Messaging.Server.QueueStore.Postgres
import Simplex.Messaging.Server.QueueStore.Postgres.Migrations
import Simplex.Messaging.Server.QueueStore.Types (QueueStoreClass (..))
#endif

type AEntityTransmission e = (ACorrId, ConnId, AEvent e)

-- deriving instance Eq (ValidFileDescription p)

shouldRespond :: (HasCallStack, MonadUnliftIO m, Eq a, Show a) => m a -> a -> m ()
a `shouldRespond` r = withFrozenCallStack $ withTimeout a (`shouldBe` r)

(##>) :: (HasCallStack, MonadUnliftIO m) => m (AEntityTransmission e) -> AEntityTransmission e -> m ()
a ##> t = a `shouldRespond` t

(=##>) :: (Show a, HasCallStack, MonadUnliftIO m) => m a -> (HasCallStack => a -> Bool) -> m ()
a =##> p =
  withTimeout a $ \r -> do
    unless (p r) $ liftIO $ putStrLn $ "value failed predicate: " <> show r
    r `shouldSatisfy` p

withTimeout :: (HasCallStack, MonadUnliftIO m) => m a -> (HasCallStack => a -> Expectation) -> m ()
withTimeout a test =
  timeout 10_000000 a >>= \case
    Nothing -> error "operation timed out"
    Just t -> liftIO $ test t

get :: (MonadIO m, HasCallStack) => AgentClient -> m (AEntityTransmission 'AEConn)
get c = withFrozenCallStack $ get' @'AEConn c

rfGet :: (MonadIO m, HasCallStack) => AgentClient -> m (AEntityTransmission 'AERcvFile)
rfGet c = withFrozenCallStack $ get' @'AERcvFile c

sfGet :: (MonadIO m, HasCallStack) => AgentClient -> m (AEntityTransmission 'AESndFile)
sfGet c = withFrozenCallStack $ get' @'AESndFile c

nGet :: (MonadIO m, HasCallStack) => AgentClient -> m (AEntityTransmission 'AENone)
nGet c = withFrozenCallStack $ get' @'AENone c

get' :: forall e m. (MonadIO m, AEntityI e, HasCallStack) => AgentClient -> m (AEntityTransmission e)
get' c = withFrozenCallStack $ do
  (corrId, connId, AEvt e cmd) <- pGet c
  case testEquality e (sAEntity @e) of
    Just Refl -> pure (corrId, connId, cmd)
    _ -> error $ "unexpected command " <> show cmd

pGet :: forall m. MonadIO m => AgentClient -> m ATransmission
pGet c = pGet' c True

pGet' :: forall m. MonadIO m => AgentClient -> Bool -> m ATransmission
pGet' c skipWarn = do
  t@(_, _, AEvt _ cmd) <- atomically (readTBQueue $ subQ c)
  case cmd of
    CONNECT {} -> pGet c
    DISCONNECT {} -> pGet c
    ERR (BROKER _ (NETWORK _)) -> pGet c
    MWARN {} | skipWarn -> pGet c
    RFWARN {} | skipWarn -> pGet c
    SFWARN {} | skipWarn -> pGet c
    _ -> pure t

waitDisconnected :: HasCallStack => AgentClient -> IO ()
waitDisconnected c =
  timeout 5000000 (atomically $ readTBQueue $ subQ c) >>= \case
    Just (_, _, AEvt SAENone (CONNECT _ _)) -> waitDisconnected c
    Just (_, _, AEvt SAENone (DISCONNECT _ _)) -> pure ()
    r -> error $ "expected DISCONNECT, received " <> show r

pattern CONF :: ConfirmationId -> [SMPServer] -> ConnInfo -> AEvent e
pattern CONF conId srvs connInfo <- A.CONF conId PQSupportOn srvs connInfo

pattern INFO :: ConnInfo -> AEvent 'AEConn
pattern INFO connInfo = A.INFO PQSupportOn connInfo

pattern REQ :: InvitationId -> NonEmpty SMPServer -> ConnInfo -> AEvent e
pattern REQ invId srvs connInfo <- A.REQ invId PQSupportOn srvs connInfo _ _

pattern CON :: AEvent 'AEConn
pattern CON = A.CON PQEncOn

pattern Msg :: MsgBody -> AEvent e
pattern Msg msgBody <- MSG MsgMeta {integrity = MsgOk, pqEncryption = PQEncOn} _ msgBody

pattern Msg' :: AgentMsgId -> PQEncryption -> MsgBody -> AEvent e
pattern Msg' aMsgId pq msgBody <- MSG MsgMeta {integrity = MsgOk, recipient = (aMsgId, _), pqEncryption = pq} _ msgBody

pattern MsgErr :: AgentMsgId -> MsgErrorType -> MsgBody -> AEvent 'AEConn
pattern MsgErr msgId err msgBody <- MSG MsgMeta {recipient = (msgId, _), integrity = MsgError err} _ msgBody

pattern MsgErr' :: AgentMsgId -> MsgErrorType -> PQEncryption -> MsgBody -> AEvent 'AEConn
pattern MsgErr' msgId err pq msgBody <- MSG MsgMeta {recipient = (msgId, _), integrity = MsgError err, pqEncryption = pq} _ msgBody

pattern SENT :: AgentMsgId -> AEvent 'AEConn
pattern SENT msgId = A.SENT msgId Nothing

pattern Rcvd :: AgentMsgId -> AEvent 'AEConn
pattern Rcvd agentMsgId <- RCVD MsgMeta {integrity = MsgOk} [MsgReceipt {agentMsgId, msgRcptStatus = MROk}]

pattern Rcvd' :: AgentMsgId -> AgentMsgId -> AEvent 'AEConn
pattern Rcvd' aMsgId rcvdMsgId <- RCVD MsgMeta {integrity = MsgOk, recipient = (aMsgId, _)} [MsgReceipt {agentMsgId = rcvdMsgId, msgRcptStatus = MROk}]

smpCfgVPrev :: HasTestEnv => ProtocolClientConfig SMPVersion
smpCfgVPrev =
  (smpCfg agentCfg)
    { serverVRange = prevRange $ serverVRange $ smpCfg agentCfg,
      proxiedRelayVRange = prevRange $ proxiedRelayVRange $ smpCfg agentCfg
    }

-- ntfCfgVPrev :: ProtocolClientConfig NTFVersion
-- ntfCfgVPrev = (ntfCfg agentCfg) {clientALPN = Nothing, serverVRange = V.mkVersionRange (VersionNTF 1) (VersionNTF 1)}

-- currently, previous e2e version is not supported
agentCfgVPrev :: HasTestEnv => AgentConfig
agentCfgVPrev = agentCfgVPrevPQ -- {e2eEncryptVRange = prevRange $ e2eEncryptVRange agentCfg}

agentCfgVPrevPQ :: HasTestEnv => AgentConfig
agentCfgVPrevPQ =
  agentCfg
    { sndAuthAlg = C.AuthAlg C.SEd25519,
      smpAgentVRange = prevRange $ smpAgentVRange agentCfg,
      smpClientVRange = prevRange $ smpClientVRange agentCfg,
      smpCfg = smpCfgVPrev
      -- ntfCfg = ntfCfgVPrev -- previous version is not supported
    }

agentCfgRatchetVPrev :: HasTestEnv => AgentConfig
agentCfgRatchetVPrev = agentCfg {e2eEncryptVRange = prevRange $ e2eEncryptVRange agentCfg}

mkVersionRange :: Word16 -> Word16 -> VersionRange v
mkVersionRange v1 v2 = V.mkVersionRange (Version v1) (Version v2)

runRight_ :: (Eq e, Show e, HasCallStack) => ExceptT e IO () -> Expectation
runRight_ action = withFrozenCallStack $ runExceptT action `shouldReturn` Right ()

runRight :: (Show e, HasCallStack) => ExceptT e IO a -> IO a
runRight action =
  runExceptT action >>= \case
    Right x -> pure x
    Left e -> error $ "Unexpected error: " <> show e

runLeft :: (Show a, HasCallStack) => ExceptT e IO a -> IO e
runLeft action =
  runExceptT action >>= \case
    Right x -> error $ "unexpected result " <> show x
    Left e -> pure e

getInAnyOrder :: HasCallStack => AgentClient -> [ATransmission -> Bool] -> Expectation
getInAnyOrder c ts = withFrozenCallStack $ inAnyOrder (pGet c) ts

inAnyOrder :: (Show a, MonadUnliftIO m, HasCallStack) => m a -> [a -> Bool] -> m ()
inAnyOrder _ [] = pure ()
inAnyOrder g rs = withFrozenCallStack $ do
  r <- 5000000 `timeout` g >>= maybe (error "inAnyOrder timeout") pure
  let rest = filter (not . expected r) rs
  if length rest < length rs
    then inAnyOrder g rest
    else error $ "unexpected event: " <> show r
  where
    expected :: a -> (a -> Bool) -> Bool
    expected r rp = rp r

createConnection :: ConnectionModeI c => AgentClient -> UserId -> Bool -> SConnectionMode c -> Maybe CRClientData -> SubscriptionMode -> AE (ConnId, ConnectionRequestUri c)
createConnection c userId enableNtfs cMode clientData subMode = do
  (connId, CCLink cReq _) <- A.createConnection c NRMInteractive userId enableNtfs True cMode Nothing clientData IKPQOn False subMode
  pure (connId, cReq)

joinConnection :: AgentClient -> UserId -> Bool -> ConnectionRequestUri c -> ConnInfo -> SubscriptionMode -> AE (ConnId, SndQueueSecured)
joinConnection c userId enableNtfs cReq connInfo subMode = do
  (connId, _) <- A.prepareConnectionToJoin c userId enableNtfs cReq PQSupportOn
  sndSecure <- A.joinConnection c NRMInteractive userId connId enableNtfs cReq connInfo PQSupportOn subMode
  pure (connId, sndSecure)

acceptContact :: AgentClient -> UserId -> ConnId -> Bool -> ConfirmationId -> ConnInfo -> PQSupport -> SubscriptionMode -> AE SndQueueSecured
acceptContact c = A.acceptContact c NRMInteractive

subscribeConnection :: AgentClient -> ConnId -> AE ()
subscribeConnection c = void . A.subscribeConnection c

sendMessage :: AgentClient -> ConnId -> SMP.MsgFlags -> MsgBody -> AE AgentMsgId
sendMessage c connId msgFlags msgBody = do
  (msgId, pqEnc) <- A.sendMessage c connId PQEncOn msgFlags msgBody
  liftIO $ pqEnc `shouldBe` PQEncOn
  pure msgId

deleteConnection :: AgentClient -> ConnId -> AE ()
deleteConnection c = A.deleteConnection c NRMInteractive

deleteConnections :: AgentClient -> [ConnId] -> AE (M.Map ConnId (Either AgentErrorType ()))
deleteConnections c = A.deleteConnections c NRMInteractive

getConnShortLink :: AgentClient -> UserId -> ConnShortLink c -> AE (FixedLinkData c, ConnLinkData c, ConnectionRequestUri c)
getConnShortLink c = A.getConnShortLink c NRMInteractive

setConnShortLink :: AgentClient -> ConnId -> SConnectionMode c -> UserConnLinkData c -> Maybe CRClientData -> AE (ConnShortLink c)
setConnShortLink c connId cMode uld cd = A.setConnShortLink c NRMInteractive connId cMode uld cd False Nothing

suspendConnection :: AgentClient -> ConnId -> AE ()
suspendConnection c = A.suspendConnection c NRMInteractive

functionalAPITests :: (ASrvTransport, AStoreType) -> Spec
functionalAPITests ps = do
  describe "Establishing duplex connection" $ do
    testMatrix2 ps runAgentClientTest
    it "should connect when server with multiple identities is stored" $
      withSmpServer ps testServerMultipleIdentities
    it "should connect with two peers" $
      withSmpServer ps testAgentClient3
    it "should establish connection without PQ encryption and enable it" $
      withSmpServer ps testEnablePQEncryption
    it "should refuse joining already used invitation and keep connection" $
      withSmpServer ps testJoinUsedInvitation
    it "should refuse confirmation with client version below the version of its agent" $
      withSmpServer ps testConfClientVersionBelowAgentVersion
    it "should create X25519 sender keys" $
      withSmpServer ps testX25519SndKeys
  describe "Duplex connection - delivery stress test" $ do
    describe "one way (50)" $ testMatrix2Stress ps $ runAgentClientStressTestOneWay 50
    describe "one way (200)" $ testMatrix2Stress ps $ runAgentClientStressTestOneWay 200
    describe "two way concurrently (50)" $ testMatrix2Stress ps $ runAgentClientStressTestConc 50
    describe "two way concurrently (200)" $ testMatrix2Stress ps $ runAgentClientStressTestConc 200
  describe "Establishing duplex connection, different PQ settings" $ do
    testPQMatrix2 ps $ runAgentClientTestPQ True
  describe "Establishing duplex connection v2, different Ratchet versions" $
    testRatchetMatrix2 ps runAgentClientTest
  describe "Establish duplex connection via contact address" $ do
    testMatrix2 ps runAgentClientContactTest
    it "should not decrypt contact request with zero DH secret" $ testContactRequestZeroSecret ps
    describe "should delete contact request when it is accepted" $ do
      it "request without double ratchet" $ withSmpServer ps $ testDeleteAcceptedContactRequest False False
      it "request without double ratchet, async accept" $ withSmpServer ps $ testDeleteAcceptedContactRequest False True
      it "request with double ratchet" $ withSmpServer ps $ testDeleteAcceptedContactRequest True False
      it "request with double ratchet, async accept" $ withSmpServer ps $ testDeleteAcceptedContactRequest True True
      it "request without double ratchet, async accept retried after error" $ withSmpServer ps $ testAcceptContactAsyncRetry False
      it "request with double ratchet, async accept retried after error" $ withSmpServer ps $ testAcceptContactAsyncRetry True
    it "should delete contact request without sending rejection" $ withSmpServer ps testDeleteRequestInvitation
  describe "Establish duplex connection via contact address, different PQ settings" $ do
    testPQMatrix2NoInv ps $ runAgentClientContactTestPQ True True
  describe "Establish duplex connection via contact address v2, different Ratchet versions" $
    testRatchetMatrix2 ps runAgentClientContactTest
  describe "Establish duplex connection via contact address, different PQ settings (3 clients)" $ do
    testPQMatrix3 ps $ runAgentClientContactTestPQ3 True
  describe "contact address with DR" $ do
    describe "Establish duplex connection via contact address with DR" $
      testContactDRMatrix ps
    describe "Establish duplex connection creating contact address with DR" $ do
      it "createConnection, IKPQOn" $ runCreateConnectionDRTest_ False IKPQOn PQSupportOn ps
      it "createConnection, IKUsePQ" $ runCreateConnectionDRTest_ False IKUsePQ PQSupportOn ps
      it "createConnectionAsync, IKPQOn" $ runCreateConnectionDRTest_ True IKPQOn PQSupportOn ps
      it "createConnectionAsync, IKUsePQ" $ runCreateConnectionDRTest_ True IKUsePQ PQSupportOn ps
    it "should preserve address DR keys when the link data is updated" $
      testAddressUpdatePreservesDRKeys ps
    it "should rotate address DR keys, keeping old keys for stale requesters until pruned" $
      testAddressKeyRotation ps
    it "should add DR keys to an existing address via setConnShortLink" $
      testAddDRViaSetConnShortLink ps
    it "should resume DR accept after a transient failure (reuse the send queue and ratchet)" $
      testAcceptContactDRResumeAfterOffline ps
    it "should store the ratchet when DR accept is prepared" $
      withSmpServer ps $ testAcceptContactDRPrepared False
    it "should create the ratchet at DR accept when the prepared connection has none" $
      withSmpServer ps $ testAcceptContactDRPrepared True
    it "should support rejecting contact request" $
      withSmpServer ps testRejectContactRequest
    it "should communicate rejection reason via double ratchet" $
      withSmpServer ps testRejectContactRequestDR
    it "should communicate rejection reason via double ratchet (async)" $
      withSmpServer ps testRejectContactRequestDRAsync
    it "should send a service request and receive the response" $
      withSmpServer ps testServiceRequestResponse
    it "should send a service request and receive the response (async reply)" $
      withSmpServer ps testServiceRequestResponseAsync
    it "should reject a service request with a reason" $
      withSmpServer ps testServiceRequestRejected
    it "should verify a signed service request" $
      withSmpServer ps testSignedServiceRequest
    it "should verify a signed service request (async)" $
      withSmpServer ps testSignedServiceRequestAsync
    it "should deliver a service response across server outages" $
      testServiceRequestResilient ps
  describe "Changing connection user id" $ do
    it "should change user id for new connections" $ do
      withSmpServer ps testUpdateConnectionUserId
  describe "Establishing connection asynchronously" $ do
    it "should connect with initiating client going offline" $
      withSmpServer ps testAsyncInitiatingOffline
    it "should connect with joining client going offline before its queue activation" $
      withSmpServer ps testAsyncJoiningOfflineBeforeActivation
    it "should connect with both clients going offline" $
      withSmpServer ps testAsyncBothOffline
    it "should connect on the second attempt if server was offline" $
      testAsyncServerOffline ps
    it "should restore confirmation after client restart" $
      testAllowConnectionClientRestart ps
  describe "Establishing connections with user retries" $ do
    describe "Via invitation" $ do
      it "should connect after errors" $ testInvitationErrors ps False
      it "should connect after errors with client restarts" $ testInvitationErrors ps True
    describe "Via contact" $ do
      it "should connect after errors" $ testContactErrors ps False
      it "should connect after errors with client restarts" $ testContactErrors ps True
  describe "Short connection links" $ do
    describe "should connect via 1-time short link" $ testProxyMatrix ps testInvitationShortLink
    describe "should connect via 1-time short link with async join" $ testProxyMatrix ps testInvitationShortLinkAsync
    describe "should connect via contact short link" $ testProxyMatrix ps testContactShortLink
    describe "should add short link to existing contact and connect" $ testProxyMatrix ps testAddContactShortLink
    describe "server restart" $ do
      it "should get 1-time link data after restart" $ testInvitationShortLinkRestart ps
      it "should connect via contact short link after restart" $ testContactShortLinkRestart ps
      it "should connect via added contact short link after restart" $ testAddContactShortLinkRestart ps
    it "should create and get short links with the old contact queues" $ testOldContactQueueShortLink ps
    it "should connect via prepared connection link" $ testPrepareCreateConnectionLink ps
    it "should connect via prepared invitation link" $ testPrepareCreateInvitationLink ps
    it "should not create connection for prepared invitation link with too large data" $ testPrepareInvitationLinkTooLarge ps
    it "should not create connection for prepared contact link with too large data" $ testPrepareContactLinkTooLarge ps
    it "should connect via short link prepared for existing contact connection" $ testPrepareConnShortLink ps
  describe "Message delivery" $ do
    describe "update connection agent version on received messages" $ do
      it "should increase if compatible, shouldn'ps decrease" $
        testIncreaseConnAgentVersion ps
      it "should increase to max compatible version" $
        testIncreaseConnAgentVersionMaxCompatible ps
      it "should increase when connection was negotiated on different versions" $
        testIncreaseConnAgentVersionStartDifferentVersion ps
    -- TODO PQ tests for upgrading connection to PQ encryption
    it "should deliver message after client restart" $
      testDeliverClientRestart ps
    it "should deliver messages to the user once, even if repeat delivery is made by the server (no ACK)" $
      testDuplicateMessage ps
    it "should deliver message again after client restart when a message was sent after it" $
      testDuplicateMessageAfterSent ps
    it "should acknowledge a message again after it is deleted" $
      withSmpServer ps testAckDeletedMessage
    it "should report error via msg integrity on skipped messages" $
      testSkippedMessages ps
    it "should connect to the server when server goes up if it initially was down" $
      testDeliveryAfterSubscriptionError ps
    it "should deliver messages if one of connections has quota exceeded" $
      testMsgDeliveryQuotaExceeded ps
    describe "message expiration" $ do
      it "should expire one message" $ testExpireMessage ps
      it "should expire multiple messages" $ testExpireManyMessages ps
      it "should expire one message if quota is exceeded" $ testExpireMessageQuota ps
      it "should expire multiple messages if quota is exceeded" $ testExpireManyMessagesQuota ps
      it "should report expired message when the next message is QCONT" $ testExpireMessageBeforeQCONT ps
    describe "joining a full contact address" $ do
      it "should retry joining until the address has space" $ testJoinFullContactAsync ps
      it "should fail joining after quota exceeded timeout" $ testJoinFullContactAsyncExpire ps
    it "should drop message after too many receive attempts" $ testDropMsgAfterRcvAttempts ps
#if !defined(dbPostgres)
    -- TODO [postgres] restore from outdated db backup (we use copyFile/renameFile for sqlite)
    describe "Ratchet synchronization" $ do
      it "should report ratchet de-synchronization, synchronize ratchets" $
        testRatchetSync ps
      it "should synchronize ratchets after server being offline" $
        testRatchetSyncServerOffline ps
      it "should synchronize ratchets after client restart" $
        testRatchetSyncClientRestart ps
      it "should synchronize ratchets after suspend/foreground" $
        testRatchetSyncSuspendForeground ps
      it "should synchronize ratchets when clients start synchronization simultaneously" $
        testRatchetSyncSimultaneous ps
      it "should ignore replayed ratchet key after expired hashes are deleted" $
        testRatchetSyncReplayedKey ps
      it "should synchronize ratchets when synchronization is forced again" $
        testRatchetSyncRepeated ps
      it "should not mark ratchet key as processed when ratchet recreation fails" $
        testRatchetSyncFailedKeyNotProcessed ps
      it "should not store reply ratchet key when ratchet recreation fails" $
        testRatchetSyncFailedRecreationNoReply ps
      it "should not store ratchet key when starting synchronization fails" $
        testRatchetSyncStartFailedNoKey ps
#endif
    describe "Subscription mode OnlyCreate" $ do
      it "messages delivered only when polled" $
        withSmpServer ps testOnlyCreatePull
  describe "Inactive client disconnection" $ do
    it "should disconnect clients without subs if they were inactive longer than TTL" $
      testInactiveNoSubs ps
    it "should NOT disconnect inactive clients when they have subscriptions" $
      testInactiveWithSubs ps
    it "should NOT disconnect active clients" $
      testActiveClientNotDisconnected ps
  describe "Starting agent" $
    it "should not start agent after the start timed out" testAgentStartTimeout
  describe "Suspending agent" $ do
    it "should update client when agent is suspended" $
      withSmpServer ps testSuspendingAgent
    it "should complete sending messages when agent is suspended" $
      testSuspendingAgentCompleteSending ps
    it "should suspend agent on timeout, even if pending messages not sent" $
      testSuspendingAgentTimeout ps
    it "should send messages queued after file is sent before agent is suspended" $
      testSuspendingAgentCompleteSendingFile ps
  describe "Batching SMP commands" $ do
    it "should subscribe to multiple (200) subscriptions with batching" $
      testBatchedSubscriptions 200 20 ps
    it "should subscribe to multiple (6) subscriptions with batching" $
      testBatchedSubscriptions 6 3 ps
    it "should subscribe to multiple connections with pending messages" $
      withSmpServer ps $
        testBatchedPendingMessages 10 5
  describe "Batch send messages" $ do
    it "should send multiple messages to the same connection" $ withSmpServer ps testSendMessagesB
#if !defined(dbPostgres)
    it "should refuse to send to a connection held by another device" $ withSmpServer ps testSendNotHeld
    it "should move a connection to another device" $ withSmpServer ps testMoveConnection
    it "should take a connection without its ratchet and agree a new one" $ withSmpServer ps testTakeConnectionNoRatchet
    it "should send messages between devices in the device message envelope" $ withSmpServer ps testDeviceMessages
    it "should give a connection to the device that asks for it" $ withSmpServer ps testRequestConnection
    it "should give a connection to the device that asked while the connection was on its way to this device" $ withSmpServer ps testRequestBeforeGrant
    it "should drop a kept request when the device that asked sends another lease message" $ withSmpServer ps $ testKeptRequestNotAnswered KeptThenLater
    it "should not answer a kept request of the device that gave the connection" $ withSmpServer ps $ testKeptRequestNotAnswered KeptFromGranter
    it "should not answer a kept request after 10 seconds" $ withSmpServer ps $ testKeptRequestNotAnswered KeptOld
    it "should keep the request of a device of another user apart" $ withSmpServer ps testKeptRequestOtherUser
    it "should not give a connection back to the device that gave it after its request" $ withSmpServer ps testRetryNotAnsweredAfterGrant
    it "should give a connection to the device that asked 10 seconds after this device got it and did not send" $ withSmpServer ps testRetryAfterWanted
    it "should answer a request that it tried to answer after the device that asked gave it another connection" $ withSmpServer ps testRetryAfterOtherGrant
    it "should answer a kept request after the device that asked gave it another connection" $ withSmpServer ps testKeptRequestAfterOtherGrant
    it "should limit the requests to a device that is offline and send the deferred ones when it comes back" $ withSmpServer ps testRequestsToOfflineDevice
    it "should send a request again to a device that did not answer it after 10 seconds" $ withSmpServer ps testRequestRepeatedToQuietDevice
    it "should send probe requests past the limit of requests to a device that sends nothing" $ withSmpServer ps testRequestProbes
    it "should keep the back-off, the limit and the probes of the requests to a device that sends nothing after a restart" $ withSmpServer ps testRequestCountsAfterRestart
    it "should give connections to a device that did not ask for them" $ withSmpServer ps testReleaseConnections
    it "should give a connection with many messages that have no receipt" $ withSmpServer ps $ testGrantSize 100 0
    it "should give a connection with 10000 messages that have no receipt" $ withSmpServer ps $ testGrantSize 100 10000
    it "should give the hashes of the received messages as the hash and the time" $ withSmpServer ps $ testGrantRcvHashes 100
    it "should complete a grant of many parts when the device that gets it comes online" $ withSmpServer ps $ testGrantOffline 2000 False
    it "should complete a grant of many parts after the device that gives it was restarted" $ withSmpServer ps $ testGrantOffline 2000 True
    it "should send a grant again after a restart when its parts expired while the queue was full" $ withSmpServer ps $ testGrantOffline' 2000 True True
    it "should send a grant again in the same run when its parts expired while the queue was full" $ withSmpServer ps $ testGrantOffline' 2000 False True
    it "should keep the connections given to another device when the profile is deleted here" $ withSmpServer ps testDeleteUserAfterRelease
    it "should not give a connection to a device that the user did not confirm" $ withSmpServer ps testPreparedDevice
    it "should not take a connection by force before the other devices confirmed this one" $ withSmpServer ps testUnconfirmedNoForce
    it "should keep the devices of one user apart from the other users of the agent" $ withSmpServer ps testDevicesPerUser
    it "should not send or read while the device connections are not confirmed" $ testLeaseFence ps
    it "should tell the client that the fence of the devices of a user is closed while a device connection is not confirmed, without other connections" $ testUserDevicesFence ps
    it "should close the fence of the devices of a user once this device left the profile (E9vf12)" $ withSmpServer ps testUserDevicesFenceLeft
    it "should stop a forgotten device that holds the connection before taking it by force" $ withSmpServer ps testForcedTakeover
    it "should give the connection after a forced takeover to a device that knows a higher epoch of the older chain" $ withSmpServer ps testForcedEpochOwnView
    it "should give the connection after a forced takeover to a device that took a grant of the older chain after the takeover started" $ withSmpServer ps testForcedEpochOldChainGrants
    it "should take a grant of a newer chain before the notice of its forced takeover, whatever its epoch" $ withSmpServer ps testForcedEpochNewerChainFirst
    it "should agree the keys and send after a restart when the agent stopped right after a forced takeover held the connection" $ withSmpServer ps $ testForcedTakeStopped False
    it "should not give a connection taken by force before its keys are agreed, and give it with the ratchet after" $ withSmpServer ps $ testForcedTakeStopped True
    it "should not give a held connection that has no ratchet" $ withSmpServer ps testGrantNoRatchet
    it "should not end a forced takeover while a connection prepared for a device is not deleted" $ withSmpServer ps $ testForcedTakeoverWaits forcedPreparedDropped
    it "should not end a forced takeover while a connection prepared for a device is not confirmed" $ withSmpServer ps $ testForcedTakeoverWaits forcedPreparedConfirmed
    it "should not end a forced takeover while a message of a device is not acknowledged" $ withSmpServer ps $ testForcedTakeoverWaits forcedDeviceMsgUnread
    it "should notify a device of a forced takeover when it confirmed this device during the takeover" $ withSmpServer ps $ testForcedTakeoverWaits forcedConfirmedLate
    it "should not end a forced takeover while the client waits for the list of the devices" $ withSmpServer ps $ testForcedTakeoverWaits forcedListWait
    it "should not take by force a connection that the device does not have" $ withSmpServer ps testForcedTakeoverNotHad
    it "should not take a connection by force on a device that left the profile" $ withSmpServer ps testForcedTakeoverLeft
    it "should not grant on a request queued before a start ahead of the notices read after it, without park data (lease, b48)" $ withSmpServer ps testLeaseStaleRequestB48
    it "should not grant on a request while a notice of a forced takeover waits to be processed (lease, E9vf11)" $ withSmpServer ps testLeaseGrantFenceMsgQ
    it "should not grant on a request with a notice of a forced takeover behind it on the same queue (lease, E9vf11)" $ withSmpServer ps testLeaseGrantFenceSameQueue
    it "should get a connection back when its grant waits behind the full queue of a device that is offline" $ withSmpServer ps $ testForcedGrantQueued 2000 False GBForce
    it "should not end a forced takeover before a device that is offline got a grant whose last part was tried" $ withSmpServer ps $ testForcedGrantQueued 690 True GBForce
    it "should get a connection back when asked for while its grant waits behind the full queue of a device that is offline" $ withSmpServer ps $ testForcedGrantQueued 2000 False GBRequest
    it "should get a connection back when the connection to a device that is offline is deleted while its grant waits behind the full queue, and not deliver the grant" $ withSmpServer ps $ testForcedGrantQueued 2000 False GBDelete
    it "should send while another device writes to this one all the time" $ withSmpServer ps testFenceDeviceStream
    it "should connect again and send when the connection to the router of a device stops answering" $ testFenceDeadSession ps
    it "should drop a SEND on a leased connection held past the send deadline and send it after checking the fence again" $ withSmpServer ps testSendDeadlineLate
    it "should not send a SEND held past the send deadline while the fence closed meanwhile" $ testSendDeadlineFenceClosed ps
    it "should abort the session of a SEND on a leased connection that is not answered within the send deadline, mark it dirty and send it again" $ testSendDeadlineAbort ps
    it "should set the user timeout on a socket and close it with an RST" testAbortSocket
    it "should report a dirty connection during the wait of a forced takeover, and the forcer should agree the keys once more after the takeover's keys" $ testLeaseReport RCDirty ps
    it "should not report a clean connection after a forced takeover" $ testLeaseReport RCClean ps
    it "should report a dirty connection to the forcer when another device relays the notice first" $ testLeaseReport RCRelayed ps
    it "should report a dirty connection after a forced takeover when it starts again, and the forcer should agree the keys once more" $ testLeaseReport RCDirtyRestart ps
    it "should report a dirty connection that it gave away after a forced takeover" $ testLeaseReport RCDirtyGaveAway ps
    it "should mark a leased connection dirty when the router answered its SEND later than the send deadline" $ withSmpServer ps testSendDirtyLateAnswer
    it "should mark a held leased connection dirty when the agent starts with its SEND waiting" $ withSmpServer ps $ testSendDirtyAtStart ps
    it "should ignore a report of a connection held outside a forced chain, encoded so that older builds ignore it" $ withSmpServer ps testLeaseReportIgnored
    it "should refuse a grant on a device that left the profile" $ withSmpServer ps testLeftRefusesGrant
    it "should take back a grant that was not delivered when the connection to its device is deleted" $ withSmpServer ps testReclaimGrant
    it "should not take back a grant after the notice of a forced takeover of another device" $ withSmpServer ps testReclaimGrantForced
    it "should not take back a grant whose last part the router took when the connection to its device is deleted" $ withSmpServer ps testReclaimGrantTaken
    it "should not end the subscription of the device that got a connection next when the subscription after taking back a grant is on its way" $ withSmpServer ps $ testReclaimSubscribe RRSubOnItsWay
    it "should not subscribe or tell the client after taking back a grant when the connection was given again first" $ withSmpServer ps $ testReclaimSubscribe RRGivenFirst
    it "should tell the client the error of the subscription after taking back a grant" $ withSmpServer ps $ testReclaimSubscribe RRConnDeleted
    it "should acknowledge the messages of a device when they are stored and give them again after a restart" $ withSmpServer ps testDeviceMsgAckedEarly
    it "should stop holding everything when the device reads its removal, before its client does anything" $ withSmpServer ps testRemovedStopsAtOnce
    it "should keep the notice of a removal for a device that cannot be reached, and stop the device when it comes back" $ testRemovalNoticeNotAged ps
    it "should not end a forced takeover while the notice of a device that cannot be reached waits" $ testForcedNoticeNotAged ps
    it "should use the waiting notice of a forced takeover after a restart only when the device had confirmed before it" $ testForcedNoticeReuse ps
    it "should delete the waiting notices of a forced takeover that is cancelled" $ testForcedNoticeCancelled ps
    it "should not rotate the queues of a connection to a device with agent version 7" $ withSmpServer ps testDeviceRotationV7
    it "should keep the old queue of a connection to a device after a rotation while its router cannot be reached" $ testDeviceSwitchDeadOldServer ps
    it "should not end a forced takeover while its notice waits for the old queue of a device connection that rotates" $ testForcedOnDeviceRotation RNBeforeQAdd ps
    it "should keep the holder fenced until it reads the notice of a forced takeover on the new queue of a device connection that rotates" $ testForcedOnDeviceRotation RNAfterQAdd ps
    it "should not send on a leased connection after a message of a device was lost until the device confirmed again" $ withSmpServer ps testDeviceRcvLost
    it "should not take a confirmation without the leases of a device as the end of a lost message of it" $ withSmpServer ps testDeviceRcvLostOldConfirm
    it "should ask for a resync when a message of a device cannot be decrypted, also when upstream lets it pass" $ withSmpServer ps testDeviceRcvLostResync
    it "should not send, ask for or take connections after the router of a device connection answered AUTH, until the device connection is deleted" $ testDeviceRcvAuth ps
    it "should not end a forced takeover while the router of a device refuses its notice with AUTH, until the user forgets the device" $ withSmpServer ps $ testForcedNoticeAuth GoneForgotten
    it "should end a forced takeover whose notice the router of a device refuses with AUTH when the connection to the device is deleted" $ withSmpServer ps $ testForcedNoticeAuth GoneLeft
    it "should not give up the notice of a removal that the router of a device refuses with AUTH until the user forgets the device" $ withSmpServer ps testRemovalNoticeAuth
    it "should keep the epoch of a forced takeover of a connection that is deleted here and send it with the leases" $ withSmpServer ps testDeletedConnTombstone
    it "should not take a grant from a device that this device forgot" $ withSmpServer ps testForgottenGrantDropped
    it "should drop every lease of a database that was restored from an earlier run, and take the connection back after the devices sent their leases" $ withSmpServer ps $ testRestoredDropsLeases RestoredEarlierRun
    it "should drop every lease of a database that the chat marked as imported, also with its identity file" $ withSmpServer ps $ testRestoredDropsLeases RestoredImported
    it "should not detect a database restored with its identity file and without the mark (a named limit)" $ withSmpServer ps $ testRestoredDropsLeases RestoredUndetected
    it "should list the device that a restored profile waits for until it answers the new keys with its leases" $ withSmpServer ps $ testRestoredWaitingDevices WaitedAnswers
    it "should list the device that a restored profile waits for until the user forgets it" $ withSmpServer ps $ testRestoredWaitingDevices WaitedForgotten
    it "should make the other devices of a restored profile wait for a state request after the commit of a device forgotten before the backup" $ withSmpServer ps testRestoredForgottenBefore
    it "should keep the loss of a forgotten device that no restore waited for at the commit of a removal" $ withSmpServer ps testRemovalCommitNotRearmed
    it "should end the quarantine of a restore when a device was forgotten and its removal committed before the backup" $ withSmpServer ps $ testRestoredAfterCommit CommitRecorded
    it "should end the quarantine of a restore when the removal was committed before the agent recorded commits" $ withSmpServer ps $ testRestoredAfterCommit CommitOldDb
#endif
    it "should send messages to the 2 connections" $ withSmpServer ps testSendMessagesB2
  describe "Async agent commands" $ do
    describe "connect using async agent commands" $
      testBasicMatrix2 ps testAsyncCommands
    it "should add short link data using async agent command" $
      testSetConnShortLinkAsync ps
    it "should get short link data and join connection using async agent commands" $
      testGetConnShortLinkAsync ps
    it "should restore and complete async commands on restart" $
      testAsyncCommandsRestore ps
    describe "accept connection using async command" $
      testBasicMatrix2 ps testAcceptContactAsync
    it "should delete connections using async command when server connection fails" $
      testDeleteConnectionAsync ps
    it "join connection when reply queue creation fails" $
      testJoinConnectionAsyncReplyError ps
    describe "delete connection waiting for delivery" $ do
      it "should delete connection immediately if there are no pending messages" $
        testWaitDeliveryNoPending ps
      it "should delete connection after waiting for delivery to complete" $
        testWaitDelivery ps
      it "should delete connection if message can't be delivered due to AUTH error" $
        testWaitDeliveryAUTHErr ps
      it "should delete connection by timeout even if message wasn't delivered" $
        testWaitDeliveryTimeout ps
      it "should delete connection by timeout, message in progress can be delivered" $
        testWaitDeliveryTimeout2 ps
  describe "Users" $ do
    it "should create and delete user with connections" $
      withSmpServer ps testUsers
    it "should create and delete user without connections" $
      withSmpServer ps testDeleteUserQuietly
    it "should create and delete user with connections when server connection fails" $
      testUsersNoServer ps
    it "should connect two users and switch session mode" $
      withSmpServer ps testTwoUsers
  describe "Client service certificates" $ do
    it "should connect, subscribe and reconnect as a service" $ testClientServiceConnection ps
    it "should re-subscribe when service ID changed" $ testClientServiceIDChange ps
    it "should clear pending service sub when service unavailable" $ testServiceUnavailableClearsPending ps
    it "should recover when service ID changes on reconnect" $ testServiceIdChangeOnReconnect ps
    it "should handle service unavailable on startup" $ testServiceUnavailableOnStartup ps
    it "migrate connections to and from service" $ testMigrateConnectionsToService ps
  describe "Connection switch" $ do
    describe "should switch delivery to the new queue with fast rotation" $
      testServerMatrix2 ps testFastSwitchConnection
    it "should switch delivery to the new queue when the old server is down" $
      testFastSwitchDeadOldServer ps
    it "should drain the old queue after QEND on the new queue" $
      testFastSwitchDrainOldQueue ps
    it "should drain the old queue after QEND on the new queue and restart" $
      testFastSwitchDrainOldQueueRestart ps
    describe "should switch delivery to the new queue" $
      testServerMatrix2 ps testSwitchConnection
    describe "should switch to new queue asynchronously" $
      testServerMatrix2 ps testSwitchAsync
    describe "should delete connection during switch" $
      testServerMatrix2 ps testSwitchDelete
    describe "should abort switch in Started phase" $
      testServerMatrix2 ps testAbortSwitchStarted
    describe "should abort switch in Started phase, reinitiate immediately" $
      testServerMatrix2 ps testAbortSwitchStartedReinitiate
    describe "should prohibit to abort switch in Secured phase" $
      testServerMatrix2 ps testCannotAbortSwitchSecured
    describe "should switch two connections simultaneously" $
      testServerMatrix2 ps testSwitch2Connections
    describe "should switch two connections simultaneously, abort one" $
      testServerMatrix2 ps testSwitch2ConnectionsAbort1
  describe "SMP basic auth" $ do
    forM_ ([prevVersion currentServerSMPRelayVersion, currentServerSMPRelayVersion] :: [VersionSMP]) $ \v -> do
      let baseId = 1
          sqSecured = True
      describe ("v" <> show v <> ": with server auth") $ do
        --                                       allow NEW | server auth, v | clnt1 auth, v  | clnt2 auth, v    |  2 - success, 1 - JOIN fail, 0 - NEW fail
        it "success                " $ testBasicAuth ps True (Just "abcd", v) (Just "abcd", v) (Just "abcd", v) sqSecured baseId `shouldReturn` 2
        it "disabled               " $ testBasicAuth ps False (Just "abcd", v) (Just "abcd", v) (Just "abcd", v) sqSecured baseId `shouldReturn` 0
        it "NEW fail, no auth      " $ testBasicAuth ps True (Just "abcd", v) (Nothing, v) (Just "abcd", v) sqSecured baseId `shouldReturn` 0
        it "NEW fail, bad auth     " $ testBasicAuth ps True (Just "abcd", v) (Just "wrong", v) (Just "abcd", v) sqSecured baseId `shouldReturn` 0
        it "JOIN fail, no auth     " $ testBasicAuth ps True (Just "abcd", v) (Just "abcd", v) (Nothing, v) sqSecured baseId `shouldReturn` 1
        it "JOIN fail, bad auth    " $ testBasicAuth ps True (Just "abcd", v) (Just "abcd", v) (Just "wrong", v) sqSecured baseId `shouldReturn` 1
      describe ("v" <> show v <> ": no server auth") $ do
        it "success     " $ testBasicAuth ps True (Nothing, v) (Nothing, v) (Nothing, v) sqSecured baseId `shouldReturn` 2
        it "srv disabled" $ testBasicAuth ps False (Nothing, v) (Nothing, v) (Nothing, v) sqSecured baseId `shouldReturn` 0
        it "auth fst    " $ testBasicAuth ps True (Nothing, v) (Just "abcd", v) (Nothing, v) sqSecured baseId `shouldReturn` 2
        it "auth snd    " $ testBasicAuth ps True (Nothing, v) (Nothing, v) (Just "abcd", v) sqSecured baseId `shouldReturn` 2
        it "auth both   " $ testBasicAuth ps True (Nothing, v) (Just "abcd", v) (Just "abcd", v) sqSecured baseId `shouldReturn` 2
        it "auth, disabled" $ testBasicAuth ps False (Nothing, v) (Just "abcd", v) (Just "abcd", v) sqSecured baseId `shouldReturn` 0
  describe "SMP server test via agent API" $ do
    it "should pass without basic auth" $ testSMPServerConnectionTest ps Nothing (noAuthSrv testSMPServer2) `shouldReturn` Right (Just (Right testServerInformation))
    let srv1 :: HasTestEnv => SMPServer
        srv1 = testSMPServer2 {keyHash = "1234"}
    it "should fail with incorrect fingerprint" $ do
      testSMPServerConnectionTest ps Nothing (noAuthSrv srv1) `shouldReturn` Left (ProtocolTestFailure TSConnect $ BROKER (B.unpack $ strEncode srv1) $ NETWORK NEUnknownCAError)
    describe "server with password" $ do
      let auth = Just "abcd"
          srv :: HasTestEnv => Maybe BasicAuth -> SMPServerWithAuth
          srv = ProtoServerWithAuth testSMPServer2
          authErr :: HasTestEnv => ProtocolTestFailure
          authErr = ProtocolTestFailure TSCreateQueue $ SMP (B.unpack $ strEncode testSMPServer2) AUTH
      it "should pass with correct password" $ testSMPServerConnectionTest ps auth (srv auth) `shouldReturn` Right (Just (Right testServerInformation))
      it "should fail without password" $ testSMPServerConnectionTest ps auth (srv Nothing) `shouldReturn` Left authErr
      it "should fail with incorrect password" $ testSMPServerConnectionTest ps auth (srv $ Just "wrong") `shouldReturn` Left authErr
  describe "getConnectionVerifyCodes" $
    it "should return the same codes for both peers" $
      withSmpServer ps testConnectionVerifyCodes
  describe "Delivery receipts" $ do
    it "should send and receive delivery receipt" $ withSmpServer ps testDeliveryReceipts
    it "should deliver receipt again after client restart without acknowledgement" $ testDuplicateReceipt ps False False
    it "should deliver receipt again after client restart before its status is saved" $ testDuplicateReceipt ps True False
    it "should deliver receipt again after client restart when a message was sent after it" $ testDuplicateReceipt ps False True
    it "should delete sent message after its receipt is acknowledged" $ withSmpServer ps testReceiptDeletesSentMessage
    it "should accept and delete receipt for deleted sent message" $ withSmpServer ps testReceiptForDeletedSentMessage
    it "send delivery receipts concurrently with messages" $ testDeliveryReceiptsConcurrent ps
  describe "Connections with apps of earlier versions" $ do
    describe "app with agent versions 2-6, client versions 1-3, e2e versions 2-3" $
      appVersionTests ps 6 (appVersionsCfg (2, 6) (1, 3) (2, 3))
    describe "app with agent versions 2-7, client versions 1-3, e2e versions 2-3" $
      appVersionTests ps 7 (appVersionsCfg (2, 7) (1, 3) (2, 3))
    describe "app with agent versions 2-7, client versions 1-4, e2e versions 2-3" $
      appVersionTests ps 7 (appVersionsCfg (2, 7) (1, 4) (2, 3))
    describe "app with agent versions 6-8, client versions 1-4, e2e version 3" $
      appVersionTests ps 8 (appVersionsCfg (6, 8) (1, 4) (3, 3))

functionalAPITimingTests :: (ASrvTransport, AStoreType) -> Spec
functionalAPITimingTests ps = do
  describe "user network info" $ do
    it "should wait for user network" testWaitForUserNetwork
    it "should not reset online to offline if happens too quickly" testDoNotResetOnlineToOffline
    it "should resume multiple threads" testResumeMultipleThreads
  describe "SMP queue info" $ do
    it "server should respond with queue and subscription information" $
      withSmpServer ps testServerQueueInfo
  case ps of
    (_, ASType SQSMemory _) ->
      describe "Client notices" $ do
        it "should create client notice" $ testClientNotice ps
    _ -> pure ()

testBasicAuth :: HasTestEnv => (ASrvTransport, AStoreType) -> Bool -> (Maybe BasicAuth, VersionSMP) -> (Maybe BasicAuth, VersionSMP) -> (Maybe BasicAuth, VersionSMP) -> SndQueueSecured -> AgentMsgId -> IO Int
testBasicAuth (t, msType) allowNewQueues srv@(srvAuth, srvVersion) clnt1 clnt2 sqSecured baseId = do
  let testCfg = updateCfg (cfgMS msType) $ \cfg' -> cfg' {allowNewQueues, newQueueBasicAuth = srvAuth, smpServerVRange = V.mkVersionRange minServerSMPRelayVersion srvVersion}
      canCreate1 = canCreateQueue allowNewQueues srv clnt1
      canCreate2 = canCreateQueue allowNewQueues srv clnt2
      expected
        | canCreate1 && canCreate2 = 2
        | canCreate1 = 1
        | otherwise = 0
  created <- withSmpServerConfigOn t testCfg testPort $ \_ -> testCreateQueueAuth clnt1 clnt2 sqSecured baseId
  created `shouldBe` expected
  pure created

canCreateQueue :: Bool -> (Maybe BasicAuth, VersionSMP) -> (Maybe BasicAuth, VersionSMP) -> Bool
canCreateQueue allowNew (srvAuth, _) (clntAuth, _) =
  allowNew && (isNothing srvAuth || srvAuth == clntAuth)

testMatrix2 :: HasCallStack => (ASrvTransport, AStoreType) -> (HasTestEnv => PQSupport -> SndQueueSecured -> Bool -> AgentClient -> AgentClient -> AgentMsgId -> IO ()) -> Spec
testMatrix2 ps runTest = do
  it "current, via proxy" $ withSmpServerProxy ps $ runTestCfgServers2 agentCfg agentCfg initAgentServersProxy 1 $ runTest PQSupportOn True True
  it "current" $ withSmpServer ps $ runTestCfg2 agentCfg agentCfg 1 $ runTest PQSupportOn True False
  it "prev" $ withSmpServer ps $ runTestCfg2 agentCfgVPrev agentCfgVPrev 1 $ runTest PQSupportOff True False
  it "prev to current" $ withSmpServer ps $ runTestCfg2 agentCfgVPrev agentCfg 1 $ runTest PQSupportOff True False
  it "current to prev" $ withSmpServer ps $ runTestCfg2 agentCfg agentCfgVPrev 1 $ runTest PQSupportOff True False

testMatrix2Stress :: HasCallStack => (ASrvTransport, AStoreType) -> (HasTestEnv => PQSupport -> Bool -> AgentClient -> AgentClient -> AgentMsgId -> IO ()) -> Spec
testMatrix2Stress ps runTest = do
  it "current, via proxy" $ withSmpServerProxy ps $ runTestCfgServers2 aCfg aCfg initAgentServersProxy 1 $ runTest PQSupportOn True
  it "current" $ withSmpServer ps $ runTestCfg2 aCfg aCfg 1 $ runTest PQSupportOn False
  it "prev" $ withSmpServer ps $ runTestCfg2 aCfgVPrev aCfgVPrev 1 $ runTest PQSupportOff False
  it "prev to current" $ withSmpServer ps $ runTestCfg2 aCfgVPrev aCfg 1 $ runTest PQSupportOff False
  it "current to prev" $ withSmpServer ps $ runTestCfg2 aCfg aCfgVPrev 1 $ runTest PQSupportOff False
  where
    aCfg, aCfgVPrev :: HasTestEnv => AgentConfig
    aCfg = agentCfg {messageRetryInterval = fastMessageRetryInterval}
    aCfgVPrev = agentCfgVPrev {messageRetryInterval = fastMessageRetryInterval}

testBasicMatrix2 :: HasCallStack => (ASrvTransport, AStoreType) -> (AgentClient -> AgentClient -> AgentMsgId -> IO ()) -> Spec
testBasicMatrix2 ps runTest = do
  it "current" $ withSmpServer ps $ runTestCfg2 agentCfg agentCfg 1 runTest
  it "prev" $ withSmpServer ps $ runTestCfg2 agentCfgVPrevPQ agentCfgVPrevPQ 1 runTest
  it "prev to current" $ withSmpServer ps $ runTestCfg2 agentCfgVPrevPQ agentCfg 1 runTest
  it "current to prev" $ withSmpServer ps $ runTestCfg2 agentCfg agentCfgVPrevPQ 1 runTest

testRatchetMatrix2 :: HasCallStack => (ASrvTransport, AStoreType) -> (HasTestEnv => PQSupport -> SndQueueSecured -> Bool -> AgentClient -> AgentClient -> AgentMsgId -> IO ()) -> Spec
testRatchetMatrix2 ps runTest = do
  it "current, via proxy" $ withSmpServerProxy ps $ runTestCfgServers2 agentCfg agentCfg initAgentServersProxy 1 $ runTest PQSupportOn True True
  it "ratchet current" $ withSmpServer ps $ runTestCfg2 agentCfg agentCfg 1 $ runTest PQSupportOn True False
  it "ratchet prev" $ withSmpServer ps $ runTestCfg2 agentCfgRatchetVPrev agentCfgRatchetVPrev 1 $ runTest PQSupportOff True False
  it "ratchets prev to current" $ withSmpServer ps $ runTestCfg2 agentCfgRatchetVPrev agentCfg 1 $ runTest PQSupportOff True False
  it "ratchets current to prev" $ withSmpServer ps $ runTestCfg2 agentCfg agentCfgRatchetVPrev 1 $ runTest PQSupportOff True False

testServerMatrix2 :: HasCallStack => (ASrvTransport, AStoreType) -> (HasTestEnv => InitialAgentServers -> IO ()) -> Spec
testServerMatrix2 ps runTest = do
  it "1 server" $ withSmpServer ps $ runTest initAgentServers
  it "2 servers" $ withSmpServers2 ps $ runTest initAgentServers2

testProxyMatrix :: HasCallStack => (ASrvTransport, AStoreType) -> (HasTestEnv => Bool -> AgentClient -> AgentClient -> IO ()) -> Spec
testProxyMatrix ps runTest = do
  it "2 servers, directly" $ withSmpServers2 ps $ withAgentClientsServers2 (agentCfg, initAgentServers) (agentCfg, initAgentServers2) $ runTest False
  it "2 servers, via proxy" $ withSmpServersProxy2 ps $ withAgentClientsServers2 (agentCfg, initAgentServersProxy) (agentCfg, initAgentServersProxy2) $ runTest True

testPQMatrix2 :: HasCallStack => (ASrvTransport, AStoreType) -> ((HasCallStack, HasTestEnv) => (AgentClient, InitialKeys) -> (AgentClient, PQSupport) -> AgentMsgId -> IO ()) -> Spec
testPQMatrix2 = pqMatrix2_ True

testPQMatrix2NoInv :: HasCallStack => (ASrvTransport, AStoreType) -> ((HasCallStack, HasTestEnv) => (AgentClient, InitialKeys) -> (AgentClient, PQSupport) -> AgentMsgId -> IO ()) -> Spec
testPQMatrix2NoInv = pqMatrix2_ False

pqMatrix2_ :: HasCallStack => Bool -> (ASrvTransport, AStoreType) -> ((HasCallStack, HasTestEnv) => (AgentClient, InitialKeys) -> (AgentClient, PQSupport) -> AgentMsgId -> IO ()) -> Spec
pqMatrix2_ pqInv ps test = do
  it "dh/dh handshake" $ runTest $ \a b -> test (a, IKPQOff) (b, PQSupportOff)
  it "dh/pq handshake" $ runTest $ \a b -> test (a, IKPQOff) (b, PQSupportOn)
  it "pq/dh handshake" $ runTest $ \a b -> test (a, IKPQOn) (b, PQSupportOff)
  it "pq/pq handshake" $ runTest $ \a b -> test (a, IKPQOn) (b, PQSupportOn)
  when pqInv $ do
    it "pq-inv/dh handshake" $ runTest $ \a b -> test (a, IKUsePQ) (b, PQSupportOff)
    it "pq-inv/pq handshake" $ runTest $ \a b -> test (a, IKUsePQ) (b, PQSupportOn)
  where
    runTest :: HasTestEnv => (AgentClient -> AgentClient -> AgentMsgId -> IO ()) -> IO ()
    runTest = withSmpServerProxy ps . runTestCfgServers2 agentCfg agentCfg initAgentServersProxy 1

testPQMatrix3 ::
  HasCallStack =>
  (ASrvTransport, AStoreType) ->
  ((HasCallStack, HasTestEnv) => (AgentClient, InitialKeys) -> (AgentClient, PQSupport) -> (AgentClient, PQSupport) -> AgentMsgId -> IO ()) ->
  Spec
testPQMatrix3 ps test = do
  it "dh" $ runTest $ \a b c -> test (a, IKPQOff) (b, PQSupportOff) (c, PQSupportOff)
  it "dh/dh/pq" $ runTest $ \a b c -> test (a, IKPQOff) (b, PQSupportOff) (c, PQSupportOn)
  it "dh/pq/dh" $ runTest $ \a b c -> test (a, IKPQOff) (b, PQSupportOn) (c, PQSupportOff)
  it "dh/pq/pq" $ runTest $ \a b c -> test (a, IKPQOff) (b, PQSupportOn) (c, PQSupportOn)
  it "pq/dh/dh" $ runTest $ \a b c -> test (a, IKPQOn) (b, PQSupportOff) (c, PQSupportOff)
  it "pq/dh/pq" $ runTest $ \a b c -> test (a, IKPQOn) (b, PQSupportOff) (c, PQSupportOn)
  it "pq/pq/dh" $ runTest $ \a b c -> test (a, IKPQOn) (b, PQSupportOn) (c, PQSupportOff)
  it "pq" $ runTest $ \a b c -> test (a, IKPQOn) (b, PQSupportOn) (c, PQSupportOn)
  where
    runTest :: HasTestEnv => (AgentClient -> AgentClient -> AgentClient -> AgentMsgId -> IO ()) -> IO ()
    runTest test' =
      withSmpServerProxy ps $
        runTestCfgServers2 agentCfg agentCfg servers 1 $ \a b baseMsgId ->
          withAgent 3 agentCfg servers testDB3 $ \c -> test' a b c baseMsgId
    servers :: HasTestEnv => InitialAgentServers
    servers = initAgentServersProxy

runTestCfg2 :: (HasCallStack, HasTestEnv) => AgentConfig -> AgentConfig -> AgentMsgId -> (HasCallStack => AgentClient -> AgentClient -> AgentMsgId -> IO ()) -> IO ()
runTestCfg2 aCfg bCfg = runTestCfgServers2 aCfg bCfg initAgentServers
{-# INLINE runTestCfg2 #-}

runTestCfgServers2 :: (HasCallStack, HasTestEnv) => AgentConfig -> AgentConfig -> InitialAgentServers -> AgentMsgId -> (HasCallStack => AgentClient -> AgentClient -> AgentMsgId -> IO ()) -> IO ()
runTestCfgServers2 aCfg bCfg servers baseMsgId runTest =
  withAgentClientsCfgServers2 aCfg bCfg servers $ \a b -> runTest a b baseMsgId
{-# INLINE runTestCfgServers2 #-}

withAgentClientsCfgServers2 :: (HasCallStack, HasTestEnv) => AgentConfig -> AgentConfig -> InitialAgentServers -> (HasCallStack => AgentClient -> AgentClient -> IO a) -> IO a
withAgentClientsCfgServers2 aCfg bCfg servers runTest =
  withAgent 1 aCfg servers testDB $ \a ->
    withAgent 2 bCfg servers testDB2 $ \b ->
      runTest a b

withAgentClientsServers2 :: (HasCallStack, HasTestEnv) => (AgentConfig, InitialAgentServers) -> (AgentConfig, InitialAgentServers) -> (HasCallStack => AgentClient -> AgentClient -> IO a) -> IO a
withAgentClientsServers2 (aCfg, aServers) (bCfg, bServers) runTest =
  withAgent 1 aCfg aServers testDB $ \a ->
    withAgent 2 bCfg bServers testDB2 $ \b ->
      runTest a b

withAgentClientsCfg2 :: (HasCallStack, HasTestEnv) => AgentConfig -> AgentConfig -> (HasCallStack => AgentClient -> AgentClient -> IO a) -> IO a
withAgentClientsCfg2 aCfg bCfg = withAgentClientsCfgServers2 aCfg bCfg initAgentServers
{-# INLINE withAgentClientsCfg2 #-}

withAgentClients2 :: (HasCallStack, HasTestEnv) => (HasCallStack => AgentClient -> AgentClient -> IO a) -> IO a
withAgentClients2 = withAgentClientsCfg2 agentCfg agentCfg
{-# INLINE withAgentClients2 #-}

withAgentClients3 :: (HasCallStack, HasTestEnv) => (HasCallStack => AgentClient -> AgentClient -> AgentClient -> IO ()) -> IO ()
withAgentClients3 runTest =
  withAgentClients2 $ \a b ->
    withAgent 3 agentCfg initAgentServers testDB3 $ \c ->
      runTest a b c

runAgentClientTest :: (HasCallStack, HasTestEnv) => PQSupport -> SndQueueSecured -> Bool -> AgentClient -> AgentClient -> AgentMsgId -> IO ()
runAgentClientTest pqSupport _sqSecured viaProxy alice bob baseId =
  runAgentClientTestPQ viaProxy (alice, IKLinkPQ pqSupport) (bob, pqSupport) baseId

runAgentClientTestPQ :: (HasCallStack, HasTestEnv) => Bool -> (AgentClient, InitialKeys) -> (AgentClient, PQSupport) -> AgentMsgId -> IO ()
runAgentClientTestPQ viaProxy (alice, aPQ) (bob, bPQ) baseId =
  runRight_ $ do
    (bobId, CCLink qInfo Nothing) <- A.createConnection alice NRMInteractive 1 True True SCMInvitation Nothing Nothing aPQ False SMSubscribe
    (aliceId, _) <- A.prepareConnectionToJoin bob 1 True qInfo bPQ
    sqSecured' <- A.joinConnection bob NRMInteractive 1 aliceId True qInfo "bob's connInfo" bPQ SMSubscribe
    liftIO $ sqSecured' `shouldBe` True
    ("", _, A.CONF confId pqSup' _ "bob's connInfo") <- get alice
    liftIO $ pqSup' `shouldBe` CR.connPQEncryption aPQ
    allowConnection alice bobId confId "alice's connInfo"
    let pqEnc = PQEncryption $ pqConnectionMode aPQ bPQ
    get alice ##> ("", bobId, A.CON pqEnc)
    get bob ##> ("", aliceId, A.INFO bPQ "alice's connInfo")
    get bob ##> ("", aliceId, A.CON pqEnc)
    -- message IDs 1 to 3 (or 1 to 4 in v1) get assigned to control messages, so first MSG is assigned ID 4
    let proxySrv = if viaProxy then Just testSMPServer else Nothing
    1 <- msgId <$> A.sendMessage alice bobId pqEnc SMP.noMsgFlags "hello"
    get alice ##> ("", bobId, A.SENT (baseId + 1) proxySrv)
    2 <- msgId <$> A.sendMessage alice bobId pqEnc SMP.noMsgFlags "how are you?"
    get alice ##> ("", bobId, A.SENT (baseId + 2) proxySrv)
    get bob =##> \case ("", c, Msg' _ pq "hello") -> c == aliceId && pq == pqEnc; _ -> False
    ackMessage bob aliceId (baseId + 1) Nothing
    get bob =##> \case ("", c, Msg' _ pq "how are you?") -> c == aliceId && pq == pqEnc; _ -> False
    ackMessage bob aliceId (baseId + 2) Nothing
    3 <- msgId <$> A.sendMessage bob aliceId pqEnc SMP.noMsgFlags "hello too"
    get bob ##> ("", aliceId, A.SENT (baseId + 3) proxySrv)
    4 <- msgId <$> A.sendMessage bob aliceId pqEnc SMP.noMsgFlags "message 1"
    get bob ##> ("", aliceId, A.SENT (baseId + 4) proxySrv)
    get alice =##> \case ("", c, Msg' _ pq "hello too") -> c == bobId && pq == pqEnc; _ -> False
    ackMessage alice bobId (baseId + 3) Nothing
    get alice =##> \case ("", c, Msg' _ pq "message 1") -> c == bobId && pq == pqEnc; _ -> False
    ackMessage alice bobId (baseId + 4) Nothing
    suspendConnection alice bobId
    5 <- msgId <$> A.sendMessage bob aliceId pqEnc SMP.noMsgFlags "message 2"
    get bob =##> \case ("", cId, MERR mId (SMP _ AUTH)) -> cId == aliceId && mId == (baseId + 5); _ -> False
    deleteConnection alice bobId
    liftIO $ noMessages alice "nothing else should be delivered to alice"
  where
    msgId = subtract baseId . fst

pqConnectionMode :: InitialKeys -> PQSupport -> Bool
pqConnectionMode pqMode1 pqMode2 = supportPQ (CR.connPQEncryption pqMode1) && supportPQ pqMode2

runAgentClientStressTestOneWay :: (HasCallStack, HasTestEnv) => Int64 -> PQSupport -> Bool -> AgentClient -> AgentClient -> AgentMsgId -> IO ()
runAgentClientStressTestOneWay n pqSupport viaProxy alice bob baseId = runRight_ $ do
  let pqEnc = PQEncryption $ supportPQ pqSupport
  (aliceId, bobId) <- makeConnection_ pqSupport alice bob
  let proxySrv = if viaProxy then Just testSMPServer else Nothing
      message i = "message " <> bshow i
  concurrently_
    ( forM_ ([1 .. n] :: [Int64]) $ \i -> do
        mId <- msgId <$> A.sendMessage alice bobId pqEnc SMP.noMsgFlags (message i)
        liftIO $ do
          mId >= i `shouldBe` True
          let getEvent =
                get alice >>= \case
                  ("", c, A.SENT mId' srv) -> c == bobId && mId' >= baseId + i && srv == proxySrv `shouldBe` True
                  ("", c, QCONT) -> do
                    c == bobId `shouldBe` True
                    getEvent
                  r -> expectationFailure $ "wrong message: " <> show r
          getEvent
    )
    ( forM_ ([1 .. n] :: [Int64]) $ \i -> do
        get bob >>= \case
          ("", c, Msg' mId pq msg) -> do
            liftIO $ c == aliceId && mId >= baseId + i && pq == pqEnc && msg == message i `shouldBe` True
            ackMessage bob aliceId mId Nothing
          r -> liftIO $ expectationFailure $ "wrong message: " <> show r
    )
  liftIO $ noMessagesIngoreQCONT alice "nothing else should be delivered to alice"
  liftIO $ noMessagesIngoreQCONT bob "nothing else should be delivered to bob"
  where
    msgId = subtract baseId . fst

runAgentClientStressTestConc :: (HasCallStack, HasTestEnv) => Int64 -> PQSupport -> Bool -> AgentClient -> AgentClient -> AgentMsgId -> IO ()
runAgentClientStressTestConc n pqSupport viaProxy alice bob _baseId = runRight_ $ do
  (aliceId, bobId) <- makeConnection_ pqSupport alice bob
  amId <- newTVarIO 0
  bmId <- newTVarIO 0
  finished <- newTVarIO (0 :: Int)
  let n2 = n `div` 2
  mapConcurrently_ id
    ( [ send alice bobId [1 .. n2],
        send alice bobId [n2 + 1 .. n],
        send bob aliceId [1 .. n2],
        send bob aliceId [n2 + 1 .. n],
        receive alice bobId amId finished (n, n, n, 2 * n),
        receive bob aliceId bmId finished (n, n, n, 2 * n)
      ] :: [ExceptT AgentErrorType IO ()]
    )
  liftIO $ noMessagesIngoreQCONT alice "nothing else should be delivered to alice"
  liftIO $ noMessagesIngoreQCONT bob "nothing else should be delivered to bob"
  where
    pqEnc = PQEncryption $ supportPQ pqSupport
    proxySrv = if viaProxy then Just testSMPServer else Nothing
    message i = "message " <> bshow i
    send :: AgentClient -> ConnId -> [Int64] -> ExceptT AgentErrorType IO ()
    send a bId = mapM_ $ \i -> void $ A.sendMessage a bId pqEnc SMP.noMsgFlags (message i)
    receive :: AgentClient -> ConnId -> TVar AgentMsgId -> TVar Int -> (Int64, Int64, Int64, Int64) -> ExceptT AgentErrorType IO ()
    receive a bId mIdVar finished acc' = loop acc' >> atomically (modifyTVar' finished (+ 1)) >> liftIO drain
      where
        drain =
          timeout 100000 (get a) >>= \case
            Just ("", _, QCONT) -> drain
            Just r -> expectationFailure $ "unexpected: " <> show r
            Nothing -> do
              allFinished <- (== 2) <$> readTVarIO finished
              unless allFinished drain
        loop (0, 0, 0, 0) = pure ()
        loop acc@(s, !m, !r, !o) =
          timeout 10000000 (get a) >>= \case
            Nothing -> error $ "timeout " <> show acc
            Just evt -> case evt of
              ("", c, A.SENT _mId srv) -> do
                liftIO $ c == bId && srv == proxySrv `shouldBe` True
                unless (s > 0) $ error "unexpected SENT"
                loop (s - 1, m, r, o)
              ("", c, QCONT) -> do
                liftIO $ c == bId `shouldBe` True
                loop  (s, m, r, o)
              ("", c, Msg' mId pq msg) -> do
                -- tests that mId increases
                liftIO $ (mId >) <$> atomically (swapTVar mIdVar mId) `shouldReturn` True
                liftIO $ c == bId && pq == pqEnc && ("message " `B.isPrefixOf` msg) `shouldBe` True
                ackMessageAsync a "123" bId mId (Just "")
                unless (m > 0) $ error "unexpected MSG"
                loop (s, m - 1, r, o)
              ("", c, Rcvd' mId _rcvdMsgId) -> do
                liftIO $ (mId >) <$> atomically (swapTVar mIdVar mId) `shouldReturn` True
                liftIO $ c == bId `shouldBe` True
                ackMessageAsync a "123" bId mId Nothing
                unless (r > 0) $ error "unexpected RCVD"
                loop (s, m, r - 1, o)
              ("123", c, OK) -> do
                liftIO $ c == bId `shouldBe` True
                unless (o > 0) $ error "unexpected OK"
                loop (s, m, r, o - 1)
              _ -> liftIO $ expectationFailure $ "unexpected: " <> show r

testJoinUsedInvitation :: (HasCallStack, HasTestEnv) => IO ()
testJoinUsedInvitation =
  withAgentClients2 $ \alice bob -> runRight_ $ do
    (bobId, CCLink qInfo Nothing) <- A.createConnection alice NRMInteractive 1 True True SCMInvitation Nothing Nothing (IKLinkPQ PQSupportOn) False SMSubscribe
    (aliceId, _) <- A.prepareConnectionToJoin bob 1 True qInfo PQSupportOn
    _ <- A.joinConnection bob NRMInteractive 1 aliceId True qInfo "bob's connInfo" PQSupportOn SMSubscribe
    ("", _, A.CONF confId _ _ "bob's connInfo") <- get alice
    allowConnection alice bobId confId "alice's connInfo"
    get alice ##> ("", bobId, A.CON PQEncOn)
    get bob ##> ("", aliceId, A.INFO PQSupportOn "alice's connInfo")
    get bob ##> ("", aliceId, A.CON PQEncOn)
    (aliceId', _) <- A.prepareConnectionToJoin bob 1 True qInfo PQSupportOn
    r <- liftIO . runExceptT $ A.joinConnection bob NRMInteractive 1 aliceId' True qInfo "bob's connInfo" PQSupportOn SMSubscribe
    liftIO $ r `shouldBe` Left (CONN DUPLICATE "")
    exchangeGreetings alice bobId bob aliceId

testConfClientVersionBelowAgentVersion :: (HasCallStack, HasTestEnv) => IO ()
testConfClientVersionBelowAgentVersion =
  withAgentClientsCfg2 agentCfg agentCfg {smpClientVRange = mkVersionRange 1 2} $ \alice bob -> runRight_ $ do
    (bobId, CCLink qInfo Nothing) <- A.createConnection alice NRMInteractive 1 True True SCMInvitation Nothing Nothing (IKLinkPQ PQSupportOn) False SMSubscribe
    (aliceId, _) <- A.prepareConnectionToJoin bob 1 True qInfo PQSupportOn
    _ <- A.joinConnection bob NRMInteractive 1 aliceId True qInfo "bob's connInfo" PQSupportOn SMSubscribe
    get alice =##> \case ("", c, ERR (AGENT A_VERSION)) -> c == bobId; _ -> False

testX25519SndKeys :: (HasCallStack, HasTestEnv) => IO ()
testX25519SndKeys =
  withAgentClients2 $ \alice bob -> do
    (aliceId, bobId) <- runRight $ makeConnection alice bob
    checkX25519SndKey alice bobId
    checkX25519SndKey bob aliceId

checkX25519SndKey :: AgentClient -> ConnId -> IO ()
checkX25519SndKey c connId = do
  Right (SomeConn _ (DuplexConnection _ _ (SndQueue {sndPrivateKey = C.APrivateAuthKey C.SX25519 _} :| _))) <- withTransaction (store $ agentEnv c) (`getConn` connId)
  pure ()

testEnablePQEncryption :: (HasCallStack, HasTestEnv) => IO ()
testEnablePQEncryption =
  withAgentClients2 $ \ca cb -> runRight_ $ do
    g <- liftIO C.newRandom
    (aId, bId) <- makeConnection_ PQSupportOff ca cb
    let a = (ca, aId)
        b = (cb, bId)
    (a, 2, "msg 1") \#>\ b
    (b, 3, "msg 2") \#>\ a
    -- 45 bytes is used by agent message envelope inside double ratchet message envelope
    let largeMsg g' pqEnc = atomically $ C.randomBytes (e2eEncAgentMsgLength pqEnc - 45) g'
    lrg <- largeMsg g PQSupportOff
    (a, 4, lrg) \#>\ b
    (b, 5, lrg) \#>\ a
    -- switched to smaller envelopes (before reporting PQ encryption enabled)
    sml <- largeMsg g PQSupportOn
    -- fail because of message size
    Left (A.CMD LARGE _) <- tryError $ A.sendMessage ca bId PQEncOn SMP.noMsgFlags lrg
    (7, PQEncOff) <- A.sendMessage ca bId PQEncOn SMP.noMsgFlags sml
    get ca =##> \case ("", connId, SENT 7) -> connId == bId; _ -> False
    get cb =##> \case ("", connId, MsgErr' 6 MsgSkipped {} PQEncOff msg') -> connId == aId && msg' == sml; _ -> False
    ackMessage cb aId 6 Nothing
    -- -- fail in reply to sync IDss
    Left (A.CMD LARGE _) <- tryError $ A.sendMessage cb aId PQEncOn SMP.noMsgFlags lrg
    (8, PQEncOff) <- A.sendMessage cb aId PQEncOn SMP.noMsgFlags sml
    get cb =##> \case ("", connId, SENT 8) -> connId == aId; _ -> False
    get ca =##> \case ("", connId, MsgErr' 8 MsgSkipped {} PQEncOff msg') -> connId == bId && msg' == sml; _ -> False
    ackMessage ca bId 8 Nothing
    (a, 9, sml) \#>! b
    -- PQ encryption now enabled
    (b, 10, sml) !#>! a
    (a, 11, sml) !#>! b
    (b, 12, sml) !#>! a
    -- disabling PQ encryption
    (a, 13, sml) !#>\ b
    (b, 14, sml) !#>\ a
    (a, 15, sml) \#>\ b
    (b, 16, sml) \#>\ a
    -- enabling PQ encryption again
    (a, 17, sml) \#>! b
    (b, 18, sml) \#>! a
    (a, 19, sml) \#>! b
    (b, 20, sml) !#>! a
    (a, 21, sml) !#>! b
    -- disabling PQ encryption again
    (b, 22, sml) !#>\ a
    (a, 23, sml) !#>\ b
    (b, 24, sml) \#>\ a
    (a, 25, sml) \#>\ b
    -- PQ encryption is now disabled, but support remained enabled, so we still cannot send larger messages
    Left (A.CMD LARGE _) <- tryError $ A.sendMessage ca bId PQEncOff SMP.noMsgFlags (sml <> "123456")
    Left (A.CMD LARGE _) <- tryError $ A.sendMessage cb aId PQEncOff SMP.noMsgFlags (sml <> "123456")
    pure ()
  where
    (\#>\) = PQEncOff `sndRcv` PQEncOff
    (\#>!) = PQEncOff `sndRcv` PQEncOn
    (!#>!) = PQEncOn `sndRcv` PQEncOn
    (!#>\) = PQEncOn `sndRcv` PQEncOff

sndRcv :: PQEncryption -> PQEncryption -> ((AgentClient, ConnId), AgentMsgId, MsgBody) -> (AgentClient, ConnId) -> ExceptT AgentErrorType IO ()
sndRcv pqEnc pqEnc' ((c1, id1), mId, msg) (c2, id2) = do
  r <- A.sendMessage c1 id2 pqEnc' SMP.noMsgFlags msg
  liftIO $ r `shouldBe` (mId, pqEnc)
  get c1 =##> \case ("", connId, SENT mId') -> connId == id2 && mId' == mId; _ -> False
  get c2 =##> \case ("", connId, Msg' mId' pq msg') -> connId == id1 && mId' == mId && msg' == msg && pq == pqEnc; _ -> False
  ackMessage c2 id1 mId Nothing

testAgentClient3 :: (HasCallStack, HasTestEnv) => IO ()
testAgentClient3 =
  withAgentClients3 $ \a b c -> runRight_ $ do
    (aIdForB, bId) <- makeConnection a b
    (aIdForC, cId) <- makeConnection a c

    2 <- sendMessage a bId SMP.noMsgFlags "b4"
    2 <- sendMessage a cId SMP.noMsgFlags "c4"
    3 <- sendMessage a bId SMP.noMsgFlags "b5"
    3 <- sendMessage a cId SMP.noMsgFlags "c5"
    liftIO $
      getInAnyOrder
        a
        [ \case ("", connId, AEvt SAEConn (SENT 2)) -> connId == bId; _ -> False,
          \case ("", connId, AEvt SAEConn (SENT 2)) -> connId == cId; _ -> False,
          \case ("", connId, AEvt SAEConn (SENT 3)) -> connId == bId; _ -> False,
          \case ("", connId, AEvt SAEConn (SENT 3)) -> connId == cId; _ -> False
        ]
    get b =##> \case ("", connId, Msg "b4") -> connId == aIdForB; _ -> False
    ackMessage b aIdForB 2 Nothing
    get b =##> \case ("", connId, Msg "b5") -> connId == aIdForB; _ -> False
    ackMessage b aIdForB 3 Nothing
    get c =##> \case ("", connId, Msg "c4") -> connId == aIdForC; _ -> False
    ackMessage c aIdForC 2 Nothing
    get c =##> \case ("", connId, Msg "c5") -> connId == aIdForC; _ -> False
    ackMessage c aIdForC 3 Nothing

runAgentClientContactTest :: (HasCallStack, HasTestEnv) => PQSupport -> SndQueueSecured -> Bool -> AgentClient -> AgentClient -> AgentMsgId -> IO ()
runAgentClientContactTest pqSupport sqSecured viaProxy alice bob baseId =
  runAgentClientContactTestPQ sqSecured viaProxy (alice, IKLinkPQ pqSupport) (bob, pqSupport) baseId

runAgentClientContactTestPQ :: (HasCallStack, HasTestEnv) => SndQueueSecured -> Bool -> (AgentClient, InitialKeys) -> (AgentClient, PQSupport) -> AgentMsgId -> IO ()
runAgentClientContactTestPQ sqSecured viaProxy (alice, aPQ) (bob, bPQ) baseId =
  runRight_ $ do
    (_, CCLink qInfo Nothing) <- A.createConnection alice NRMInteractive 1 True True SCMContact Nothing Nothing aPQ False SMSubscribe
    (aliceId, _) <- A.prepareConnectionToJoin bob 1 True qInfo bPQ
    sqSecuredJoin <- A.joinConnection bob NRMInteractive 1 aliceId True qInfo "bob's connInfo" bPQ SMSubscribe
    liftIO $ sqSecuredJoin `shouldBe` False -- joining via contact address connection
    ("", _, A.REQ invId pqSup' _ "bob's connInfo" _ _) <- get alice
    liftIO $ pqSup' `shouldBe` PQSupportOn
    (bobId, _) <- A.prepareConnectionToAccept alice 1 True invId (CR.connPQEncryption aPQ)
    sqSecured' <- acceptContact alice 1 bobId True invId "alice's connInfo" (CR.connPQEncryption aPQ) SMSubscribe
    liftIO $ sqSecured' `shouldBe` sqSecured
    ("", _, A.CONF confId pqSup'' _ "alice's connInfo") <- get bob
    liftIO $ pqSup'' `shouldBe` bPQ
    allowConnection bob aliceId confId "bob's connInfo"
    let pqEnc = PQEncryption $ pqConnectionMode aPQ bPQ
    get alice ##> ("", bobId, A.INFO (CR.connPQEncryption aPQ) "bob's connInfo")
    get alice ##> ("", bobId, A.CON pqEnc)
    get bob ##> ("", aliceId, A.CON pqEnc)
    -- message IDs 1 to 3 (or 1 to 4 in v1) get assigned to control messages, so first MSG is assigned ID 4
    let proxySrv = if viaProxy then Just testSMPServer else Nothing
    1 <- msgId <$> A.sendMessage alice bobId pqEnc SMP.noMsgFlags "hello"
    get alice ##> ("", bobId, A.SENT (baseId + 1) proxySrv)
    2 <- msgId <$> A.sendMessage alice bobId pqEnc SMP.noMsgFlags "how are you?"
    get alice ##> ("", bobId, A.SENT (baseId + 2) proxySrv)
    get bob =##> \case ("", c, Msg' _ pq "hello") -> c == aliceId && pq == pqEnc; _ -> False
    ackMessage bob aliceId (baseId + 1) Nothing
    get bob =##> \case ("", c, Msg' _ pq "how are you?") -> c == aliceId && pq == pqEnc; _ -> False
    ackMessage bob aliceId (baseId + 2) Nothing
    3 <- msgId <$> A.sendMessage bob aliceId pqEnc SMP.noMsgFlags "hello too"
    get bob ##> ("", aliceId, A.SENT (baseId + 3) proxySrv)
    4 <- msgId <$> A.sendMessage bob aliceId pqEnc SMP.noMsgFlags "message 1"
    get bob ##> ("", aliceId, A.SENT (baseId + 4) proxySrv)
    get alice =##> \case ("", c, Msg' _ pq "hello too") -> c == bobId && pq == pqEnc; _ -> False
    ackMessage alice bobId (baseId + 3) Nothing
    get alice =##> \case ("", c, Msg' _ pq "message 1") -> c == bobId && pq == pqEnc; _ -> False
    ackMessage alice bobId (baseId + 4) Nothing
    suspendConnection alice bobId
    5 <- msgId <$> A.sendMessage bob aliceId pqEnc SMP.noMsgFlags "message 2"
    get bob =##> \case ("", cId, MERR mId (SMP _ AUTH)) -> cId == aliceId && mId == (baseId + 5); _ -> False
    deleteConnection alice bobId
    liftIO $ noMessages alice "nothing else should be delivered to alice"
  where
    msgId = subtract baseId . fst

testContactRequestZeroSecret :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testContactRequestZeroSecret ps = withSmpServer ps $ withAgentClients2 $ \alice bob -> do
  (contactId, qInfo@(CRContactUri ConnReqUriData {crSmpQueues = SMPQueueUri _ SMPQueueAddress {senderId} :| _} _)) <- runRight $ createConnection alice 1 True SCMContact Nothing SMSubscribe
  (_, cReq) <- runRight $ createConnection bob 1 True SCMInvitation Nothing SMSubscribe
  g <- C.newRandom
  (_, pk) <- atomically $ C.generateKeyPair g
  nonce <- atomically $ C.randomCbNonce g
  let k = C.PublicKeyX25519 . throwCryptoError . X25519.publicKey $ B.replicate 32 '\0'
      inv = AgentInvitation {agentVersion = currentSMPAgentVersion, connReq = cReq, connInfo = "bob's connInfo"}
  Right encBody <- pure $ C.cbEncrypt (C.dh' k pk) nonce (smpEncode $ SMP.ClientMessage SMP.PHEmpty $ smpEncode inv) SMP.e2eEncConfirmationLength
  let msg = smpEncode $ SMP.ClientMsgEnvelope (SMP.PubHeader SMP.currentSMPClientVersion (Just k)) nonce encBody
  ts <- getCurrentTime
  smp <- either (fail . show) pure =<< getProtocolClient g NRMInteractive (1, testSMPServer, Nothing) defaultSMPClientConfig [] Nothing ts (\_ -> pure ())
  runRight_ $ sendSMPMessage smp NRMInteractive Nothing senderId SMP.noMsgFlags msg
  get alice ##> ("", contactId, ERR $ AGENT $ A_CRYPTO DECRYPT_CB)
  runRight_ $ do
    void $ joinConnection bob 1 True qInfo "bob's connInfo" SMSubscribe
    get alice =##> \case ("", c, REQ _ _ "bob's connInfo") -> c == contactId; _ -> False

testDeleteAcceptedContactRequest :: (HasCallStack, HasTestEnv) => Bool -> Bool -> IO ()
testDeleteAcceptedContactRequest useDR asyncAccept =
  withAgentClients2 $ \alice bob -> runRight_ $ do
    (addrConnId, CCLink connReq Nothing) <- A.createConnection alice NRMInteractive 1 True True SCMContact Nothing Nothing IKPQOn useDR SMSubscribe
    (aliceId, _) <- A.prepareConnectionToJoin bob 1 True connReq PQSupportOn
    void $ A.joinConnection bob NRMInteractive 1 aliceId True connReq "bob's connInfo" PQSupportOn SMSubscribe
    ("", _, A.REQ invId _ _ "bob's connInfo" binding _) <- get alice
    liftIO $ isRatchet binding `shouldBe` useDR
    liftIO $ connInvitations alice `shouldReturn` [(invId, Just addrConnId)]
    (bobId, _) <- A.prepareConnectionToAccept alice 1 True invId PQSupportOn
    if asyncAccept
      then do
        liftIO $ setUserNetworkInfo alice $ UserNetworkInfo UNNone False
        acceptContactAsync alice "1" bobId True invId "alice's connInfo" PQSupportOn SMSubscribe
        liftIO $ connInvitations alice `shouldReturn` []
        liftIO $ setUserNetworkInfo alice $ UserNetworkInfo UNOther True
        get alice =##> \case ("1", c, A.JOINED _) -> c == bobId; _ -> False
      else do
        void $ acceptContact alice 1 bobId True invId "alice's connInfo" PQSupportOn SMSubscribe
        liftIO $ connInvitations alice `shouldReturn` []
    ("", _, A.CONF confId _ _ "alice's connInfo") <- get bob
    allowConfirmGreet alice bobId bob aliceId confId IKPQOn $ PQEncryption $ pqConnectionMode IKPQOn PQSupportOn
  where
    isRatchet = \case
      CRBRatchet _ -> True
      CRBRequest _ -> False

testAcceptContactAsyncRetry :: (HasCallStack, HasTestEnv) => Bool -> IO ()
testAcceptContactAsyncRetry useDR = withAgent 2 agentCfg initAgentServers testDB2 $ \bob -> do
  (addrConnId, invId, aliceId) <- withAgent 1 agentCfg initAgentServers testDB $ \alice -> runRight $ do
    (addrConnId, CCLink connReq Nothing) <- A.createConnection alice NRMInteractive 1 True True SCMContact Nothing Nothing IKPQOn useDR SMSubscribe
    (aliceId, _) <- A.prepareConnectionToJoin bob 1 True connReq PQSupportOn
    void $ A.joinConnection bob NRMInteractive 1 aliceId True connReq "bob's connInfo" PQSupportOn SMSubscribe
    ("", _, A.REQ invId _ _ "bob's connInfo" _ _) <- get alice
    pure (addrConnId, invId, aliceId)
  withAgent 3 agentCfg initAgentServers testDB $ \alice -> do
    (bobId, _) <- runRight $ A.prepareConnectionToAccept alice 1 True invId PQSupportOn
    withTransaction (store $ agentEnv alice) (`DB.execute_` "ALTER TABLE commands RENAME TO commands_")
    Left (A.INTERNAL e) <- runExceptT $ acceptContactAsync alice "1" bobId True invId "alice's connInfo" PQSupportOn SMSubscribe
    e `shouldContain` "commands"
    withTransaction (store $ agentEnv alice) (`DB.execute_` "ALTER TABLE commands_ RENAME TO commands")
    connInvitations alice `shouldReturn` [(invId, Just addrConnId)]
    runRight_ $ do
      acceptContactAsync alice "1" bobId True invId "alice's connInfo" PQSupportOn SMSubscribe
      liftIO $ connInvitations alice `shouldReturn` []
      get alice =##> \case ("1", c, A.JOINED _) -> c == bobId; _ -> False
      ("", _, A.CONF confId _ _ "alice's connInfo") <- get bob
      allowConfirmGreet alice bobId bob aliceId confId IKPQOn $ PQEncryption $ pqConnectionMode IKPQOn PQSupportOn

testDeleteRequestInvitation :: (HasCallStack, HasTestEnv) => IO ()
testDeleteRequestInvitation =
  withAgentClients2 $ \alice bob -> runRight_ $ do
    (addrConnId, CCLink connReq Nothing) <- A.createConnection alice NRMInteractive 1 True True SCMContact Nothing Nothing IKPQOn True SMSubscribe
    (aliceId, _) <- A.prepareConnectionToJoin bob 1 True connReq PQSupportOn
    void $ A.joinConnection bob NRMInteractive 1 aliceId True connReq "bob's connInfo" PQSupportOn SMSubscribe
    ("", _, A.REQ invId _ _ "bob's connInfo" _ True) <- get alice
    liftIO $ connInvitations alice `shouldReturn` [(invId, Just addrConnId)]
    deleteRequestInvitation alice invId
    liftIO $ connInvitations alice `shouldReturn` []
    deleteRequestInvitation alice invId
    liftIO $ noMessages bob "nothing delivered to bob"

allowConfirmGreet :: HasCallStack => AgentClient -> ConnId -> AgentClient -> ConnId -> ConfirmationId -> InitialKeys -> PQEncryption -> ExceptT AgentErrorType IO ()
allowConfirmGreet alice bobId bob aliceId confId addrIK pqEnc = do
  allowConnection bob aliceId confId "bob's connInfo"
  get alice ##> ("", bobId, A.INFO (CR.connPQEncryption addrIK) "bob's connInfo")
  get alice ##> ("", bobId, A.CON pqEnc)
  get bob ##> ("", aliceId, A.CON pqEnc)
  exchangeGreetings_ pqEnc alice bobId bob aliceId

-- DR-advertising contact address, across accept/join modes, InitialKeys, and joiner PQ
runAgentClientContactDRTest_ :: (HasCallStack, HasTestEnv) => Bool -> Bool -> InitialKeys -> Bool -> PQSupport -> (ASrvTransport, AStoreType) -> IO ()
runAgentClientContactDRTest_ asyncAccept asyncJoin addrIK useDR bPQ ps = withSmpServer ps $ withAgentClients2 $ \alice bob -> do
  g <- C.newRandom
  rootKey <- atomically $ C.generateKeyPair g
  linkEntId <- atomically $ C.randomBytes 32 g
  let userCtData = UserContactData {direct = True, owners = [], relays = [], userData = UserLinkData "test user data", ratchetKeys = Nothing}
      userLinkData = UserContactLinkData userCtData
      pqEnc = PQEncryption $ pqConnectionMode addrIK bPQ
  runRight_ $ do
    (ccLink@(CCLink _ (Just shortLink)), preparedParams) <- A.prepareConnectionLink alice 1 rootKey linkEntId True Nothing addrIK True Nothing
    _ <- A.createConnectionForLink alice NRMInteractive 1 True ccLink preparedParams userLinkData SMSubscribe
    (_, ContactLinkData _ userCtData', connReq') <- getConnShortLink bob 1 shortLink
    -- the advertised bundle carries a KEM only for IKUsePQ (PQ from message 1)
    liftIO $ case ratchetKeys userCtData' of
      Just (_, CR.E2ERatchetParamsUri _ _ _ kem_) ->
        isJust kem_ `shouldBe` supportPQ (CR.initialPQEncryption False addrIK)
      Nothing -> expectationFailure "address must advertise DR ratchet keys"
    -- classic (non-DR) join drops the address keys from the request
    let connReqJoin = if useDR then connReq' else case connReq' of CRContactUri d _ -> CRContactUri d Nothing
    (aliceId, _) <- A.prepareConnectionToJoin bob 1 True connReqJoin bPQ
    if asyncJoin
      then do
        A.joinConnectionAsync bob "join" False aliceId True connReqJoin "bob's connInfo" bPQ SMSubscribe
        get bob =##> \case ("join", c, A.JOINED sqSecured) -> c == aliceId && not sqSecured; _ -> False
      else do
        sqSecuredJoin <- A.joinConnection bob NRMInteractive 1 aliceId True connReqJoin "bob's connInfo" bPQ SMSubscribe
        liftIO $ sqSecuredJoin `shouldBe` False
    ("", _, A.REQ invId reqPQ _ "bob's connInfo" _ _) <- get alice
    liftIO $ reqPQ `shouldBe` PQSupportOn
    (bobId, _) <- A.prepareConnectionToAccept alice 1 True invId (CR.connPQEncryption addrIK)
    if asyncAccept
      then do
        acceptContactAsync alice "accept" bobId True invId "alice's connInfo" (CR.connPQEncryption addrIK) SMSubscribe
        get alice =##> \case ("accept", c, A.JOINED _) -> c == bobId; _ -> False
      else void $ acceptContact alice 1 bobId True invId "alice's connInfo" (CR.connPQEncryption addrIK) SMSubscribe
    ("", _, A.CONF confId confPQ _ "alice's connInfo") <- get bob
    liftIO $ confPQ `shouldBe` bPQ
    allowConfirmGreet alice bobId bob aliceId confId addrIK pqEnc

-- DR advertising via createConnection (sync) and createConnectionAsync (async NEW), reaching newRcvConnSrv
runCreateConnectionDRTest_ :: (HasCallStack, HasTestEnv) => Bool -> InitialKeys -> PQSupport -> (ASrvTransport, AStoreType) -> IO ()
runCreateConnectionDRTest_ asyncNew addrIK bPQ ps = withSmpServer ps $ withAgentClients2 $ \alice bob -> do
  let userLinkData = UserContactLinkData UserContactData {direct = True, owners = [], relays = [], userData = UserLinkData "test user data", ratchetKeys = Nothing}
      pqEnc = PQEncryption $ pqConnectionMode addrIK bPQ
  runRight_ $ do
    connReq <-
      if asyncNew
        then do
          addrConnId <- prepareConnectionToCreate alice 1 True SCMContact (CR.connPQEncryption addrIK)
          createConnectionAsync alice "1" addrConnId True SCMContact addrIK True SMSubscribe
          ("1", _, INV (ACR SCMContact cReq)) <- get alice
          pure cReq
        else do
          (_, CCLink cReq _) <- A.createConnection alice NRMInteractive 1 True True SCMContact (Just userLinkData) Nothing addrIK True SMSubscribe
          pure cReq
    let CRContactUri _ addrKeys_ = connReq
    liftIO $ case addrKeys_ of
      Just (_, CR.E2ERatchetParamsUri _ _ _ kem_) -> isJust kem_ `shouldBe` supportPQ (CR.initialPQEncryption False addrIK)
      Nothing -> expectationFailure "createConnection must advertise DR ratchet keys"
    (aliceId, _) <- A.prepareConnectionToJoin bob 1 True connReq bPQ
    void $ A.joinConnection bob NRMInteractive 1 aliceId True connReq "bob's connInfo" bPQ SMSubscribe
    ("", _, A.REQ invId _ _ "bob's connInfo" _ _) <- get alice
    (bobId, _) <- A.prepareConnectionToAccept alice 1 True invId (CR.connPQEncryption addrIK)
    void $ acceptContact alice 1 bobId True invId "alice's connInfo" (CR.connPQEncryption addrIK) SMSubscribe
    ("", _, A.CONF confId _ _ "alice's connInfo") <- get bob
    allowConfirmGreet alice bobId bob aliceId confId addrIK pqEnc

testContactDRMatrix :: HasCallStack => (ASrvTransport, AStoreType) -> Spec
testContactDRMatrix ps = do
  describe "DR join (ratchet from the invitation)" $ drRows False True False
  describe "classic join, ratchet keys ignored" $ drRows False False False
  describe "DR join, async accept (JOIN command)" $ drRows True True False
  describe "DR join, async join (JOIN command)" $ drRows False True True
  where
    drRows asyncAccept useDR asyncJoin = do
      it "IKPQOff, dh join" $ runAgentClientContactDRTest_ asyncAccept asyncJoin IKPQOff useDR PQSupportOff ps
      it "IKPQOff, pq join" $ runAgentClientContactDRTest_ asyncAccept asyncJoin IKPQOff useDR PQSupportOn ps
      it "IKPQOn, dh join" $ runAgentClientContactDRTest_ asyncAccept asyncJoin IKPQOn useDR PQSupportOff ps
      it "IKPQOn, pq join" $ runAgentClientContactDRTest_ asyncAccept asyncJoin IKPQOn useDR PQSupportOn ps
      it "IKUsePQ, dh join" $ runAgentClientContactDRTest_ asyncAccept asyncJoin IKUsePQ useDR PQSupportOff ps
      it "IKUsePQ, pq join" $ runAgentClientContactDRTest_ asyncAccept asyncJoin IKUsePQ useDR PQSupportOn ps

joinContactDR :: HasCallStack => AgentClient -> AgentClient -> ConnectionRequestUri 'CMContact -> InitialKeys -> PQEncryption -> ExceptT AgentErrorType IO ()
joinContactDR alice requester connReq addrIK pqEnc = do
  (aliceId, _) <- A.prepareConnectionToJoin requester 1 True connReq PQSupportOn
  void $ A.joinConnection requester NRMInteractive 1 aliceId True connReq "bob's connInfo" PQSupportOn SMSubscribe
  ("", _, A.REQ invId _ _ "bob's connInfo" _ _) <- get alice
  (reqId, _) <- A.prepareConnectionToAccept alice 1 True invId (CR.connPQEncryption addrIK)
  void $ acceptContact alice 1 reqId True invId "alice's connInfo" (CR.connPQEncryption addrIK) SMSubscribe
  ("", _, A.CONF confId _ _ "alice's connInfo") <- get requester
  allowConfirmGreet alice reqId requester aliceId confId addrIK pqEnc

testAddressKeyRotation :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testAddressKeyRotation ps = withSmpServer ps $ withAgentClients3 $ \alice bob carol -> do
  g <- C.newRandom
  rootKey <- atomically $ C.generateKeyPair g
  linkEntId <- atomically $ C.randomBytes 32 g
  let addrIK = IKPQOn
      userLinkData = UserContactLinkData UserContactData {direct = True, owners = [], relays = [], userData = UserLinkData "test user data", ratchetKeys = Nothing}
      connIK = IKLinkPQ (CR.connPQEncryption addrIK)
      pqEnc = PQEncryption $ pqConnectionMode addrIK PQSupportOn
  runRight_ $ do
    (ccLink@(CCLink _ (Just shortLink)), preparedParams) <- A.prepareConnectionLink alice 1 rootKey linkEntId True Nothing connIK True Nothing
    addrConnId <- A.createConnectionForLink alice NRMInteractive 1 True ccLink preparedParams userLinkData SMSubscribe
    (_, ContactLinkData _ ctData1, connReq1) <- getConnShortLink bob 1 shortLink
    let key1 = ratchetKeys ctData1
    liftIO $ key1 `shouldSatisfy` isJust
    void $ A.setConnShortLink alice NRMInteractive addrConnId SCMContact userLinkData Nothing True (Just addrIK)
    (_, ContactLinkData _ ctData2, connReq2) <- getConnShortLink carol 1 shortLink
    let key2 = ratchetKeys ctData2
    liftIO $ (key1 == key2) `shouldBe` False
    joinContactDR alice bob connReq1 addrIK pqEnc
    joinContactDR alice carol connReq2 addrIK pqEnc
    void $ A.setConnShortLink alice NRMInteractive addrConnId SCMContact userLinkData Nothing True (Just addrIK)
    void $ A.setConnShortLink alice NRMInteractive addrConnId SCMContact userLinkData Nothing True (Just addrIK)
    (aId, _) <- A.prepareConnectionToJoin bob 1 True connReq1 PQSupportOn
    void $ A.joinConnection bob NRMInteractive 1 aId True connReq1 "bob's connInfo" PQSupportOn SMSubscribe
    get alice =##> \case ("", _, A.ERR _) -> True; _ -> False

testAddDRViaSetConnShortLink :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testAddDRViaSetConnShortLink ps = withSmpServer ps $ withAgentClients2 $ \alice bob -> do
  g <- C.newRandom
  rootKey <- atomically $ C.generateKeyPair g
  linkEntId <- atomically $ C.randomBytes 32 g
  let addrIK = IKPQOn
      userLinkData = UserContactLinkData UserContactData {direct = True, owners = [], relays = [], userData = UserLinkData "test user data", ratchetKeys = Nothing}
      connIK = IKLinkPQ (CR.connPQEncryption addrIK)
  runRight_ $ do
    (ccLink@(CCLink _ (Just shortLink)), preparedParams) <- A.prepareConnectionLink alice 1 rootKey linkEntId True Nothing connIK False Nothing
    addrConnId <- A.createConnectionForLink alice NRMInteractive 1 True ccLink preparedParams userLinkData SMSubscribe
    (_, ContactLinkData _ cd0, _) <- getConnShortLink bob 1 shortLink
    liftIO $ ratchetKeys cd0 `shouldBe` Nothing
    void $ A.setConnShortLink alice NRMInteractive addrConnId SCMContact userLinkData Nothing False (Just addrIK)
    (_, ContactLinkData _ cd1, _) <- getConnShortLink bob 1 shortLink
    liftIO $ ratchetKeys cd1 `shouldSatisfy` isJust

-- updating a DR address's link data must preserve the stored ratchet keys
testAddressUpdatePreservesDRKeys :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testAddressUpdatePreservesDRKeys ps = withSmpServer ps $ withAgentClients2 $ \alice bob -> do
  g <- C.newRandom
  rootKey <- atomically $ C.generateKeyPair g
  linkEntId <- atomically $ C.randomBytes 32 g
  let addrIK = IKPQOn
      userCtData = UserContactData {direct = True, owners = [], relays = [], userData = UserLinkData "original", ratchetKeys = Nothing}
      connIK = IKLinkPQ (CR.connPQEncryption addrIK)
      bPQ = PQSupportOn
      pqEnc = PQEncryption $ pqConnectionMode addrIK bPQ
  runRight_ $ do
    (ccLink@(CCLink _ (Just shortLink)), preparedParams) <- A.prepareConnectionLink alice 1 rootKey linkEntId True Nothing connIK True Nothing
    addrConnId <- A.createConnectionForLink alice NRMInteractive 1 True ccLink preparedParams (UserContactLinkData userCtData) SMSubscribe
    (_, ContactLinkData _ published, _) <- getConnShortLink bob 1 shortLink
    liftIO $ ratchetKeys published `shouldSatisfy` isJust
    -- update passing ratchetKeys = Nothing; the stored keys must be preserved
    let updatedCtData = userCtData {userData = UserLinkData "updated", ratchetKeys = Nothing}
    shortLink' <- setConnShortLink alice addrConnId SCMContact (UserContactLinkData updatedCtData) Nothing
    liftIO $ shortLink' `shouldBe` shortLink
    (_, ContactLinkData _ updated, connReq') <- getConnShortLink bob 1 shortLink
    liftIO $ ratchetKeys updated `shouldBe` ratchetKeys published
    (aliceId, _) <- A.prepareConnectionToJoin bob 1 True connReq' bPQ
    sqSecuredJoin <- A.joinConnection bob NRMInteractive 1 aliceId True connReq' "bob's connInfo" bPQ SMSubscribe
    liftIO $ sqSecuredJoin `shouldBe` False
    ("", _, A.REQ invId _ _ "bob's connInfo" _ _) <- get alice
    (bobId, _) <- A.prepareConnectionToAccept alice 1 True invId (CR.connPQEncryption addrIK)
    _ <- acceptContact alice 1 bobId True invId "alice's connInfo" (CR.connPQEncryption addrIK) SMSubscribe
    ("", _, A.CONF confId _ _ "alice's connInfo") <- get bob
    allowConfirmGreet alice bobId bob aliceId confId addrIK pqEnc

-- a DR accept that fails at the network step after committing send queue + ratchet must resume on retry
testAcceptContactDRResumeAfterOffline :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testAcceptContactDRResumeAfterOffline ps = withAgentClients2 $ \alice bob -> do
  g <- C.newRandom
  rootKey <- atomically $ C.generateKeyPair g
  linkEntId <- atomically $ C.randomBytes 32 g
  let addrIK = IKPQOn
      userCtData = UserContactData {direct = True, owners = [], relays = [], userData = UserLinkData "u", ratchetKeys = Nothing}
      connIK = IKLinkPQ (CR.connPQEncryption addrIK)
      pqEnc = PQEncryption $ pqConnectionMode addrIK PQSupportOn
  -- set up the DR address, bob joins, alice receives REQ and pre-creates the accept connection (server up)
  (bobId, invId, aliceId) <- withSmpServerStoreLogOn ps testPort $ \_ -> runRight $ do
    (ccLink@(CCLink _ (Just shortLink)), preparedParams) <- A.prepareConnectionLink alice 1 rootKey linkEntId True Nothing connIK True Nothing
    _ <- A.createConnectionForLink alice NRMInteractive 1 True ccLink preparedParams (UserContactLinkData userCtData) SMSubscribe
    (_, _, connReq') <- getConnShortLink bob 1 shortLink
    (aId, _) <- A.prepareConnectionToJoin bob 1 True connReq' PQSupportOn
    _ <- A.joinConnection bob NRMInteractive 1 aId True connReq' "bob's connInfo" PQSupportOn SMSubscribe
    ("", _, A.REQ invId _ _ "bob's connInfo" _ _) <- get alice
    (bId, _) <- A.prepareConnectionToAccept alice 1 True invId (CR.connPQEncryption addrIK)
    pure (bId, invId, aId)
  ("", "", DOWN _ _) <- nGet alice
  ("", "", DOWN _ _) <- nGet bob
  -- server is down: the accept commits the send queue + ratchet (DB-local) then fails at the network step
  Left (BROKER _ (NETWORK _)) <- runExceptT $ acceptContact alice 1 bobId True invId "alice's connInfo" (CR.connPQEncryption addrIK) SMSubscribe
  -- server is back: retrying the same accept must reuse the committed state and complete the handshake
  withSmpServerStoreLogOn ps testPort $ \_ -> runRight_ $ do
    ("", "", UP _ _) <- nGet alice
    ("", "", UP _ _) <- nGet bob
    liftIO $ threadDelay 250000
    _ <- acceptContact alice 1 bobId True invId "alice's connInfo" (CR.connPQEncryption addrIK) SMSubscribe
    ("", _, A.CONF confId _ _ "alice's connInfo") <- get bob
    allowConfirmGreet alice bobId bob aliceId confId addrIK pqEnc

testAcceptContactDRPrepared :: (HasCallStack, HasTestEnv) => Bool -> IO ()
testAcceptContactDRPrepared ratchetDeleted =
  withAgentClients2 $ \alice bob -> runRight_ $ do
    let userLinkData = UserContactLinkData UserContactData {direct = True, owners = [], relays = [], userData = UserLinkData "test user data", ratchetKeys = Nothing}
        pqEnc = PQEncryption $ pqConnectionMode IKPQOn PQSupportOn
    (_, CCLink connReq _) <- A.createConnection alice NRMInteractive 1 True True SCMContact (Just userLinkData) Nothing IKPQOn True SMSubscribe
    (aliceId, CRBRatchet codes) <- A.prepareConnectionToJoin bob 1 True connReq PQSupportOn
    void $ A.joinConnection bob NRMInteractive 1 aliceId True connReq "bob's connInfo" PQSupportOn SMSubscribe
    ("", _, A.REQ invId _ _ "bob's connInfo" (CRBRatchet reqCodes) _) <- get alice
    (bobId, CRBRatchet acceptCodes) <- A.prepareConnectionToAccept alice 1 True invId PQSupportOn
    liftIO $ do
      reqCodes `shouldBe` codes
      acceptCodes `shouldBe` codes
    if ratchetDeleted
      then do
        liftIO $ withTransaction (store $ agentEnv alice) (`DB.execute_` "DELETE FROM ratchets")
        Left (CONN NOT_FOUND _) <- tryError $ getConnectionVerifyCodes alice bobId
        pure ()
      else getConnectionVerifyCodes alice bobId >>= liftIO . (`shouldBe` codes)
    void $ acceptContact alice 1 bobId True invId "alice's connInfo" PQSupportOn SMSubscribe
    ("", _, A.CONF confId _ _ "alice's connInfo") <- get bob
    allowConfirmGreet alice bobId bob aliceId confId IKPQOn pqEnc
    getConnectionVerifyCodes alice bobId >>= liftIO . (`shouldBe` codes)

runAgentClientContactTestPQ3 :: (HasCallStack, HasTestEnv) => Bool -> (AgentClient, InitialKeys) -> (AgentClient, PQSupport) -> (AgentClient, PQSupport) -> AgentMsgId -> IO ()
runAgentClientContactTestPQ3 viaProxy (alice, aPQ) (bob, bPQ) (tom, tPQ) baseId = runRight_ $ do
  (_, CCLink qInfo Nothing) <- A.createConnection alice NRMInteractive 1 True True SCMContact Nothing Nothing aPQ False SMSubscribe
  (bAliceId, bobId, abPQEnc) <- connectViaContact bob bPQ qInfo
  sentMessages abPQEnc alice bobId bob bAliceId
  (tAliceId, tomId, atPQEnc) <- connectViaContact tom tPQ qInfo
  sentMessages atPQEnc alice tomId tom tAliceId
  where
    msgId = subtract baseId . fst
    connectViaContact b pq qInfo = do
      (aId, _) <- A.prepareConnectionToJoin b 1 True qInfo pq
      sqSecuredJoin <- A.joinConnection b NRMInteractive 1 aId True qInfo "bob's connInfo" pq SMSubscribe
      liftIO $ sqSecuredJoin `shouldBe` False -- joining via contact address connection
      ("", _, A.REQ invId pqSup' _ "bob's connInfo" _ _) <- get alice
      liftIO $ pqSup' `shouldBe` PQSupportOn
      (bId, _) <- A.prepareConnectionToAccept alice 1 True invId (CR.connPQEncryption aPQ)
      sqSecuredAccept <- acceptContact alice 1 bId True invId "alice's connInfo" (CR.connPQEncryption aPQ) SMSubscribe
      liftIO $ sqSecuredAccept `shouldBe` True
      ("", _, A.CONF confId pqSup'' _ "alice's connInfo") <- get b
      liftIO $ pqSup'' `shouldBe` pq
      allowConnection b aId confId "bob's connInfo"
      let pqEnc = PQEncryption $ pqConnectionMode aPQ pq
      get alice ##> ("", bId, A.INFO (CR.connPQEncryption aPQ) "bob's connInfo")
      get alice ##> ("", bId, A.CON pqEnc)
      get b ##> ("", aId, A.CON pqEnc)
      pure (aId, bId, pqEnc)
    sentMessages pqEnc a bId b aId = do
      let proxySrv = if viaProxy then Just testSMPServer else Nothing
      1 <- msgId <$> A.sendMessage a bId pqEnc SMP.noMsgFlags "hello"
      get a ##> ("", bId, A.SENT (baseId + 1) proxySrv)
      get b =##> \case ("", c, Msg' _ pq "hello") -> c == aId && pq == pqEnc; _ -> False
      ackMessage b aId (baseId + 1) Nothing
      2 <- msgId <$> A.sendMessage b aId pqEnc SMP.noMsgFlags "hello too"
      get b ##> ("", aId, A.SENT (baseId + 2) proxySrv)
      get a =##> \case ("", c, Msg' _ pq "hello too") -> c == bId && pq == pqEnc; _ -> False
      ackMessage a bId (baseId + 2) Nothing

noMessages :: HasCallStack => AgentClient -> String -> Expectation
noMessages = noMessages_ False

noMessagesIngoreQCONT :: AgentClient -> String -> Expectation
noMessagesIngoreQCONT = noMessages_ True

noMessages_ :: Bool -> HasCallStack => AgentClient -> String -> Expectation
noMessages_ ingoreQCONT c err = tryGet `shouldReturn` ()
  where
    tryGet =
      50000 `timeout` get c >>= \case
        Just (_, _, QCONT) | ingoreQCONT -> noMessages_ ingoreQCONT c err
        Just msg -> error $ err <> ": " <> show msg
        Nothing -> return ()

testRejectContactRequest :: (HasCallStack, HasTestEnv) => IO ()
testRejectContactRequest =
  withAgentClients2 $ \alice bob -> runRight_ $ do
    (_addrConnId, CCLink qInfo Nothing) <- A.createConnection alice NRMInteractive 1 True True SCMContact Nothing Nothing IKPQOn False SMSubscribe
    (aliceId, _) <- A.prepareConnectionToJoin bob 1 True qInfo PQSupportOn
    sqSecured <- A.joinConnection bob NRMInteractive 1 aliceId True qInfo "bob's connInfo" PQSupportOn SMSubscribe
    liftIO $ sqSecured `shouldBe` False -- joining via contact address connection
    ("", _, A.REQ invId PQSupportOn _ "bob's connInfo" _ _) <- get alice
    Left (A.CMD PROHIBITED _) <- tryError $ rejectContact alice NRMInteractive 1 invId (Just "no rejection without double ratchet")
    rejectContact alice NRMInteractive 1 invId Nothing
    liftIO $ noMessages bob "nothing delivered to bob"

testRejectContactRequestDR :: (HasCallStack, HasTestEnv) => IO ()
testRejectContactRequestDR =
  withAgentClients2 $ \alice bob -> runRight_ $ do
    let userLinkData = UserContactLinkData UserContactData {direct = True, owners = [], relays = [], userData = UserLinkData "test user data", ratchetKeys = Nothing}
    (_addrConnId, CCLink connReq _) <- A.createConnection alice NRMInteractive 1 True True SCMContact (Just userLinkData) Nothing IKPQOn True SMSubscribe
    (aliceId, _) <- A.prepareConnectionToJoin bob 1 True connReq PQSupportOn
    void $ A.joinConnection bob NRMInteractive 1 aliceId True connReq "bob's connInfo" PQSupportOn SMSubscribe
    ("", _, A.REQ invId _ _ "bob's connInfo" _ _) <- get alice
    rejectContact alice NRMInteractive 1 invId (Just "not now")
    ("", _, A.RJCT "not now") <- get bob
    pure ()

testRejectContactRequestDRAsync :: (HasCallStack, HasTestEnv) => IO ()
testRejectContactRequestDRAsync =
  withAgentClients2 $ \alice bob -> runRight_ $ do
    let userLinkData = UserContactLinkData UserContactData {direct = True, owners = [], relays = [], userData = UserLinkData "test user data", ratchetKeys = Nothing}
    (_addrConnId, CCLink connReq _) <- A.createConnection alice NRMInteractive 1 True True SCMContact (Just userLinkData) Nothing IKPQOn True SMSubscribe
    (aliceId, _) <- A.prepareConnectionToJoin bob 1 True connReq PQSupportOn
    void $ A.joinConnection bob NRMInteractive 1 aliceId True connReq "bob's connInfo" PQSupportOn SMSubscribe
    ("", _, A.REQ invId _ _ "bob's connInfo" _ _) <- get alice
    rejectContactAsync alice "1" 1 invId (Just "not now")
    ("", _, A.RJCT "not now") <- get bob
    pure ()

serviceUserLinkData :: UserConnLinkData 'CMContact
serviceUserLinkData = UserContactLinkData UserContactData {direct = True, owners = [], relays = [], userData = UserLinkData "test user data", ratchetKeys = Nothing}

testServiceRequestResponse :: (HasCallStack, HasTestEnv) => IO ()
testServiceRequestResponse =
  withAgentClients2 $ \service client -> runRight_ $ do
    (_addrConnId, CCLink connReq _) <- A.createConnection service NRMInteractive 1 True True SCMContact (Just serviceUserLinkData) Nothing IKPQOn True SMSubscribe
    resp <- liftIO $ fst <$> concurrently
      (runRight $ sendServiceRequest client NRMInteractive 1 connReq Nothing Nothing "service request")
      (runRight_ $ do
        ("", _, SREQ invId _ "service request") <- get service
        replyConnId <- sendServiceReply service NRMInteractive 1 invId "service response"
        ("", sentConnId, A.SSENT _ _) <- get service
        liftIO $ sentConnId `shouldBe` replyConnId)
    liftIO $ resp `shouldBe` "service response"
    liftIO $ threadDelay 250000 -- let the async teardown of the reply queues settle before dispose

testServiceRequestResponseAsync :: (HasCallStack, HasTestEnv) => IO ()
testServiceRequestResponseAsync =
  withAgentClients2 $ \service client -> runRight_ $ do
    (_addrConnId, CCLink connReq _) <- A.createConnection service NRMInteractive 1 True True SCMContact (Just serviceUserLinkData) Nothing IKPQOn True SMSubscribe
    resp <- liftIO $ fst <$> concurrently
      (runRight $ sendServiceRequest client NRMInteractive 1 connReq Nothing Nothing "service request")
      (runRight_ $ do
        ("", _, SREQ invId _ "service request") <- get service
        replyConnId <- sendServiceReplyAsync service "1" 1 invId "service response"
        ("", sentConnId, A.SSENT _ _) <- get service
        liftIO $ sentConnId `shouldBe` replyConnId)
    liftIO $ resp `shouldBe` "service response"
    liftIO $ threadDelay 250000 -- let the async teardown of the reply queues settle before dispose

testServiceRequestRejected :: (HasCallStack, HasTestEnv) => IO ()
testServiceRequestRejected =
  withAgentClients2 $ \service client -> runRight_ $ do
    (_addrConnId, CCLink connReq _) <- A.createConnection service NRMInteractive 1 True True SCMContact (Just serviceUserLinkData) Nothing IKPQOn True SMSubscribe
    resp <- liftIO $ fst <$> concurrently
      (runExceptT $ sendServiceRequest client NRMInteractive 1 connReq Nothing Nothing "service request")
      (runRight_ $ do
        ("", _, SREQ invId _ "service request") <- get service
        rejectServiceRequest service NRMInteractive 1 invId (Just "not allowed"))
    liftIO $ resp `shouldBe` Left (AGENT (A_SERVICE (ASERejected "not allowed")))
    liftIO $ threadDelay 250000 -- let the async teardown of the reply queues settle before dispose

testSignedServiceRequest :: (HasCallStack, HasTestEnv) => IO ()
testSignedServiceRequest =
  withAgentClients2 $ \service client -> runRight_ $ do
    (_addrConnId, CCLink connReq _) <- A.createConnection service NRMInteractive 1 True True SCMContact (Just serviceUserLinkData) Nothing IKPQOn True SMSubscribe
    g <- liftIO C.newRandom
    (signPub, signPriv) <- liftIO $ atomically $ C.generateKeyPair g
    resp <- liftIO $ fst <$> concurrently
      (runRight $ sendServiceRequest client NRMInteractive 1 connReq Nothing (Just signPriv) "signed request")
      (runRight_ $ do
        ("", _, SREQ invId sigKey_ "signed request") <- get service
        liftIO $ sigKey_ `shouldBe` Just signPub
        void $ sendServiceReply service NRMInteractive 1 invId "service response")
    liftIO $ resp `shouldBe` "service response"
    liftIO $ threadDelay 250000 -- let the async teardown of the reply queues settle before dispose

testSignedServiceRequestAsync :: (HasCallStack, HasTestEnv) => IO ()
testSignedServiceRequestAsync =
  withAgentClients2 $ \service client -> runRight_ $ do
    (_addrConnId, CCLink connReq _) <- A.createConnection service NRMInteractive 1 True True SCMContact (Just serviceUserLinkData) Nothing IKPQOn True SMSubscribe
    g <- liftIO C.newRandom
    (signPub, signPriv) <- liftIO $ atomically $ C.generateKeyPair g
    resp <- liftIO $ fst <$> concurrently
      (runRight $ sendServiceRequestAsync client 1 connReq Nothing (Just signPriv) "signed request")
      (runRight_ $ do
        ("", _, SREQ invId sigKey_ "signed request") <- get service
        liftIO $ sigKey_ `shouldBe` Just signPub
        void $ sendServiceReply service NRMInteractive 1 invId "service response")
    liftIO $ resp `shouldBe` "service response"
    liftIO $ threadDelay 250000 -- let the async teardown of the reply queues settle before dispose

-- server down, send, up, receive, down, reply, up, receive response.
-- The request send retries the outage (bounded by serviceRequestTimeout) until the server is back; the reply is
-- queued while the server is down and delivered on reconnect (async reply via ICReplyDel); the blocking call receives it.
testServiceRequestResilient :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testServiceRequestResilient ps = withAgentClients2 $ \service client -> do
  -- server up: create the service address
  connReq <- withSmpServerStoreLogOn ps testPort $ \_ -> runRight $ do
    (_, CCLink connReq _) <- A.createConnection service NRMInteractive 1 True True SCMContact (Just serviceUserLinkData) Nothing IKPQOn True SMSubscribe
    pure connReq
  ("", "", DOWN _ _) <- nGet service
  -- server down: the async send is enqueued as a retried JOIN command and blocks for the response
  reqAsync <- async $ runExceptT $ sendServiceRequestAsync client 1 connReq Nothing Nothing "resilient request"
  threadDelay 500000 -- let the enqueued send retry against the down server before bringing it up
  -- server up: the request is delivered and the service receives it
  invId <- withSmpServerStoreLogOn ps testPort $ \_ -> do
    let upOrReq =
          pGet service >>= \case
            ("", "", AEvt SAENone (UP _ _)) -> pure $ Left ()
            ("", _, AEvt SAEConn (SREQ i _ "resilient request")) -> pure $ Right i
            r -> error $ "unexpected event: " <> show r
    ([()], [i]) <- partitionEithers <$> replicateM 2 upOrReq
    pure i
  ("", "", DOWN _ _) <- nGet service
  -- server down: the service replies; the async reply is enqueued and retried until the server is back
  replyConnId <- runRight $ sendServiceReplyAsync service "1" 1 invId "resilient response"
  -- server up: the reply is delivered, the requester's blocking call returns the response, the service gets SENT
  resp <- withSmpServerStoreLogOn ps testPort $ \_ -> do
    getInAnyOrder
      service
      [ \case ("", "", AEvt SAENone (UP _ _)) -> True; _ -> False,
        \case ("", c, AEvt SAEConn (A.SSENT _ _)) -> c == replyConnId; _ -> False
      ]
    wait reqAsync
  resp `shouldBe` Right "resilient response"

testUpdateConnectionUserId :: (HasCallStack, HasTestEnv) => IO ()
testUpdateConnectionUserId =
  withAgentClients2 $ \alice bob -> runRight_ $ do
    (connId, qInfo) <- createConnection alice 1 True SCMInvitation Nothing SMSubscribe
    newUserId <- createUser alice False [noAuthSrvCfg testSMPServer] [noAuthSrvCfg testXFTPServer]
    _ <- changeConnectionUser alice 1 connId newUserId
    (aliceId, _) <- A.prepareConnectionToJoin bob 1 True qInfo PQSupportOn
    sqSecured' <- A.joinConnection bob NRMInteractive 1 aliceId True qInfo "bob's connInfo" PQSupportOn SMSubscribe
    liftIO $ sqSecured' `shouldBe` True
    ("", _, A.CONF confId pqSup' _ "bob's connInfo") <- get alice
    liftIO $ pqSup' `shouldBe` PQSupportOn
    allowConnection alice connId confId "alice's connInfo"
    let pqEnc = CR.pqSupportToEnc PQSupportOn
    get alice ##> ("", connId, A.CON pqEnc)
    get bob ##> ("", aliceId, A.INFO PQSupportOn "alice's connInfo")
    get bob ##> ("", aliceId, A.CON pqEnc)

testAsyncInitiatingOffline :: (HasCallStack, HasTestEnv) => IO ()
testAsyncInitiatingOffline =
  withAgent 2 agentCfg initAgentServers testDB2 $ \bob -> runRight_ $ do
    alice <- liftIO $ getSMPAgentClient' 1 agentCfg initAgentServers testDB
    (bobId, cReq) <- createConnection alice 1 True SCMInvitation Nothing SMSubscribe
    liftIO $ disposeAgentClient alice

    (aliceId, sqSecured) <- joinConnection bob 1 True cReq "bob's connInfo" SMSubscribe
    liftIO $ sqSecured `shouldBe` True

    -- send messages
    msgId1 <- A.sendMessage bob aliceId PQEncOn SMP.noMsgFlags "can send 1"
    liftIO $ msgId1 `shouldBe` (2, PQEncOff)
    get bob ##> ("", aliceId, SENT 2)
    msgId2 <- A.sendMessage bob aliceId PQEncOn SMP.noMsgFlags "can send 2"
    liftIO $ msgId2 `shouldBe` (3, PQEncOff)
    get bob ##> ("", aliceId, SENT 3)

    alice' <- liftIO $ getSMPAgentClient' 3 agentCfg initAgentServers testDB
    subscribeConnection alice' bobId
    ("", _, CONF confId _ "bob's connInfo") <- get alice'
    -- receive messages
    get alice' =##> \case ("", c, Msg' mId pq "can send 1") -> c == bobId && mId == 1 && pq == PQEncOff; _ -> False
    ackMessage alice' bobId 1 Nothing
    get alice' =##> \case ("", c, Msg' mId pq "can send 2") -> c == bobId && mId == 2 && pq == PQEncOff; _ -> False
    ackMessage alice' bobId 2 Nothing
    -- for alice msg id 3 is sent confirmation, then they're matched with bob at msg id 4

    -- allow connection
    allowConnection alice' bobId confId "alice's connInfo"
    get alice' ##> ("", bobId, CON)
    get bob ##> ("", aliceId, INFO "alice's connInfo")
    get bob ##> ("", aliceId, CON)
    exchangeGreetingsMsgId 4 alice' bobId bob aliceId
    liftIO $ disposeAgentClient alice'

testAsyncJoiningOfflineBeforeActivation :: (HasCallStack, HasTestEnv) => IO ()
testAsyncJoiningOfflineBeforeActivation =
  withAgent 1 agentCfg initAgentServers testDB $ \alice -> runRight_ $ do
    bob <- liftIO $ getSMPAgentClient' 2 agentCfg initAgentServers testDB2
    (bobId, qInfo) <- createConnection alice 1 True SCMInvitation Nothing SMSubscribe
    (aliceId, sqSecured) <- joinConnection bob 1 True qInfo "bob's connInfo" SMSubscribe
    liftIO $ sqSecured `shouldBe` True
    liftIO $ disposeAgentClient bob
    ("", _, CONF confId _ "bob's connInfo") <- get alice
    allowConnection alice bobId confId "alice's connInfo"
    bob' <- liftIO $ getSMPAgentClient' 3 agentCfg initAgentServers testDB2
    subscribeConnection bob' aliceId
    get alice ##> ("", bobId, CON)
    get bob' ##> ("", aliceId, INFO "alice's connInfo")
    get bob' ##> ("", aliceId, CON)
    exchangeGreetings alice bobId bob' aliceId
    liftIO $ disposeAgentClient bob'

testAsyncBothOffline :: (HasCallStack, HasTestEnv) => IO ()
testAsyncBothOffline = do
  alice <- getSMPAgentClient' 1 agentCfg initAgentServers testDB
  bob <- getSMPAgentClient' 2 agentCfg initAgentServers testDB2
  runRight_ $ do
    (bobId, cReq) <- createConnection alice 1 True SCMInvitation Nothing SMSubscribe
    liftIO $ disposeAgentClient alice
    (aliceId, sqSecured) <- joinConnection bob 1 True cReq "bob's connInfo" SMSubscribe
    liftIO $ sqSecured `shouldBe` True
    liftIO $ disposeAgentClient bob
    alice' <- liftIO $ getSMPAgentClient' 3 agentCfg initAgentServers testDB
    subscribeConnection alice' bobId
    ("", _, CONF confId _ "bob's connInfo") <- get alice'
    allowConnection alice' bobId confId "alice's connInfo"
    bob' <- liftIO $ getSMPAgentClient' 4 agentCfg initAgentServers testDB2
    subscribeConnection bob' aliceId
    get alice' ##> ("", bobId, CON)
    get bob' ##> ("", aliceId, INFO "alice's connInfo")
    get bob' ##> ("", aliceId, CON)
    exchangeGreetings alice' bobId bob' aliceId
    liftIO $ disposeAgentClient alice'
    liftIO $ disposeAgentClient bob'

testAsyncServerOffline :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testAsyncServerOffline ps = withAgentClients2 $ \alice bob -> do
  -- create connection and shutdown the server
  (bobId, cReq) <- withSmpServerStoreLogOn ps testPort $ \_ ->
    runRight $ createConnection alice 1 True SCMInvitation Nothing SMSubscribe
  -- connection fails
  Left (BROKER _ (NETWORK _)) <- runExceptT $ joinConnection bob 1 True cReq "bob's connInfo" SMSubscribe
  ("", "", DOWN srv conns) <- nGet alice
  srv `shouldBe` testSMPServer
  conns `shouldBe` [bobId]
  -- connection succeeds after server start
  withSmpServerStoreLogOn ps testPort $ \_ -> runRight_ $ do
    ("", "", UP srv1 conns1) <- nGet alice
    liftIO $ do
      srv1 `shouldBe` testSMPServer
      conns1 `shouldBe` [bobId]
    liftIO $ threadDelay 250000
    (aliceId, sqSecured) <- joinConnection bob 1 True cReq "bob's connInfo" SMSubscribe
    liftIO $ sqSecured `shouldBe` True
    ("", _, CONF confId _ "bob's connInfo") <- get alice
    allowConnection alice bobId confId "alice's connInfo"
    get alice ##> ("", bobId, CON)
    get bob ##> ("", aliceId, INFO "alice's connInfo")
    get bob ##> ("", aliceId, CON)
    exchangeGreetings alice bobId bob aliceId

testAllowConnectionClientRestart :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testAllowConnectionClientRestart ps@(t, ASType qsType _) = do
  let initAgentServersSrv2 = initAgentServers {smp = userServers [testSMPServer2]}
  alice <- getSMPAgentClient' 1 agentCfg initAgentServers testDB
  bob <- getSMPAgentClient' 2 agentCfg initAgentServersSrv2 testDB2
  withSmpServerStoreLogOn ps testPort $ \_ -> do
    (aliceId, bobId, confId) <-
      withSmpServerConfigOn t (cfgS2QS qsType) testPort2 $ \_ -> do
        runRight $ do
          (bobId, qInfo) <- createConnection alice 1 True SCMInvitation Nothing SMSubscribe
          (aliceId, sqSecured) <- joinConnection bob 1 True qInfo "bob's connInfo" SMSubscribe
          liftIO $ sqSecured `shouldBe` True
          ("", _, CONF confId _ "bob's connInfo") <- get alice
          pure (aliceId, bobId, confId)

    ("", "", DOWN _ _) <- nGet bob

    runRight_ $ do
      allowConnectionAsync alice "1" bobId confId "alice's connInfo"
      get alice ##> ("1", bobId, OK)
      pure ()

    threadDelay 100000 -- give time to enqueue confirmation (enqueueConfirmation)
    disposeAgentClient alice
    threadDelay 250000

    alice2 <- getSMPAgentClient' 3 agentCfg initAgentServers testDB
    runRight_ $ subscribeConnection alice2 bobId
    threadDelay 500000
    withSmpServerConfigOn t (cfgS2QS qsType) testPort2 $ \_ -> do
      runRight $ do
        liftIO $ getUpInfoCon bob [aliceId] aliceId "alice's connInfo"
        get alice2 ##> ("", bobId, CON)
        exchangeGreetings alice2 bobId bob aliceId
    disposeAgentClient alice2
    disposeAgentClient bob

testInvitationErrors :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> Bool -> IO ()
testInvitationErrors ps restart = do
  a <- getAgentA
  b <- getAgentB
  (bId, cReq) <- withServer1 ps $ runRight $ createConnection a 1 True SCMInvitation Nothing SMSubscribe
  ("", "", DOWN _ [_]) <- nGet a
  (aId, _) <- runRight $ A.prepareConnectionToJoin b 1 True cReq PQSupportOn
  -- fails to secure the queue on testPort
  BROKER srv (NETWORK _) <- runLeft $ A.joinConnection b NRMInteractive 1 aId True cReq "bob's connInfo" PQSupportOn SMSubscribe
  (testPort `isSuffixOf` srv) `shouldBe` True
  withServer1 ps $ do
    ("", "", UP _ [_]) <- nGet a
    let loopSecure = do
          -- secures the queue on testPort, but fails to create reply queue on testPort2
          BROKER srv2 (NETWORK _) <- runLeft $ A.joinConnection b NRMInteractive 1 aId True cReq "bob's connInfo" PQSupportOn SMSubscribe
          unless (testPort2 `isSuffixOf` srv2) $ putStrLn "retrying secure" >> threadDelay 200000 >> loopSecure
    loopSecure
  ("", "", DOWN _ [_]) <- nGet a
  b' <- withServer2 ps $ do
    threadDelay 200000
    let loopCreate = do
          -- creates the reply queue on testPort2, but fails to send it to testPort
          BROKER srv' (NETWORK _) <- runLeft $ A.joinConnection b NRMInteractive 1 aId True cReq "bob's connInfo" PQSupportOn SMSubscribe
          unless (testPort `isSuffixOf` srv') $ putStrLn "retrying create" >> threadDelay 200000 >> loopCreate
    loopCreate
    restartAgentB restart b [aId]
  ("", "", DOWN _ [_]) <- nGet b'
  n <- withServer1 ps $ do
    ("", "", UP _ [_]) <- nGet a
    threadDelay 200000
    let loopConfirm n =
          runExceptT (A.joinConnection b' NRMInteractive 1 aId True cReq "bob's connInfo" PQSupportOn SMSubscribe) >>= \case
            Right True -> pure n
            Right r -> error $ "unexpected result " <> show r
            Left _ -> putStrLn "retrying confirm" >> threadDelay 200000 >> loopConfirm (n + 1)
    n <- loopConfirm 1
    runRight $ do
      ("", _, CONF confId _ "bob's connInfo") <- get a
      allowConnectionAsync a "1" bId confId "alice's connInfo"
      get a ##> ("1", bId, OK)
    pure n
  ("", "", DOWN _ [_]) <- nGet a
  withServer2 ps $ do
    get a ##> ("", bId, CON) -- note that server 1 is down, CON event is sent when HELLO is sent to server 2
    getUpInfoCon b' [aId] aId "alice's connInfo"
    withServer1 ps $ do
      ("", "", UP _ [_]) <- nGet a
      runRight_ $ exchangeGreetingsViaProxyMsgId_ False PQEncOn 2 (2 + n) a bId b' aId
      disposeAgentClient a
      disposeAgentClient b'

restartAgentA :: HasTestEnv => Bool -> AgentClient -> [ConnId] -> IO AgentClient
restartAgentA = restartAgent_ getAgentA

restartAgentB :: HasTestEnv => Bool -> AgentClient -> [ConnId] -> IO AgentClient
restartAgentB = restartAgent_ getAgentB

restartAgent_ :: IO AgentClient -> Bool -> AgentClient -> [ConnId] -> IO AgentClient
restartAgent_ getAgent restart c cIds
  | restart = do
      disposeAgentClient c
      threadDelay 200000
      c' <- getAgent
      rs <- runRight $ subscribeConnections c' cIds
      all isRight rs `shouldBe` True
      pure c'
  | otherwise = pure c

getUpInfoCon :: HasCallStack => AgentClient -> [ConnId] -> ConnId -> ConnInfo -> Expectation
getUpInfoCon c upConnIds connId info =
  getInAnyOrder
    c
    [ \case ("", "", AEvt SAENone (UP _ cs)) -> S.fromList cs == S.fromList upConnIds; _ -> False,
      \case ("", cId, AEvt SAEConn (INFO info')) -> cId == connId && info' == info; _ -> False,
      \case ("", cId, AEvt SAEConn CON) -> cId == connId; _ -> False
    ]

waitAck :: AgentClient -> ConnId -> IO ()
waitAck c connId = do
  ServerQueueInfo {info = QueueInfo {qiSize}} <- runRight $ getConnectionQueueInfo c NRMInteractive connId
  when (qiSize > 0) $ threadDelay 20000 >> waitAck c connId

testContactErrors :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> Bool -> IO ()
testContactErrors ps restart = do
  a <- getAgentA
  b <- getAgentB
  (contactId, cReq) <- withServer1 ps $ runRight $ createConnection a 1 True SCMContact Nothing SMSubscribe
  ("", "", DOWN _ [_]) <- nGet a
  (aId, _) <- runRight $ A.prepareConnectionToJoin b 1 True cReq PQSupportOn
  -- fails to create queue on testPort2
  BROKER srv2 (NETWORK _) <- runLeft $ A.joinConnection b NRMInteractive 1 aId True cReq "bob's connInfo" PQSupportOn SMSubscribe
  (testPort2 `isSuffixOf` srv2) `shouldBe` True
  b' <- restartAgentB restart b [aId]
  let loopCreate2 = do
        -- creates the reply queue on testPort2, but fails to send invitation to testPort
        BROKER srv' (NETWORK _) <- runLeft $ A.joinConnection b' NRMInteractive 1 aId True cReq "bob's connInfo" PQSupportOn SMSubscribe
        unless (testPort `isSuffixOf` srv') $ putStrLn "retrying create 2" >> threadDelay 200000 >> loopCreate2
  b'' <- withServer2 ps $ do
    loopCreate2
    restartAgentB restart b' [aId]
  ("", "", DOWN _ [_]) <- nGet b''
  invId <- withServer1 ps $ do
    ("", "", UP _ [_]) <- nGet a
    let loopSend = do
          -- sends the invitation to testPort
          runExceptT (A.joinConnection b'' NRMInteractive 1 aId True cReq "bob's connInfo" PQSupportOn SMSubscribe) >>= \case
            Right False -> pure ()
            Right r -> error $ "unexpected result " <> show r
            Left _ -> putStrLn "retrying send" >> threadDelay 200000 >> loopSend
    loopSend
    ("", _, A.REQ invId PQSupportOn _ "bob's connInfo" _ _) <- get a
    waitAck a contactId
    pure invId
  ("", "", DOWN _ [_]) <- nGet a
  (bId, _) <- runRight $ A.prepareConnectionToAccept a 1 True invId PQSupportOn
  withServer2 ps $ do
    ("", "", UP _ [_]) <- nGet b''
    let loopSecure = do
          -- secures the queue on testPort2, but fails to create reply queue on testPort
          BROKER srv (NETWORK _) <- runLeft $ acceptContact a 1 bId True invId "alice's connInfo" PQSupportOn SMSubscribe
          unless (testPort `isSuffixOf` srv) $ putStrLn "retrying secure" >> threadDelay 200000 >> loopSecure
    loopSecure
  ("", "", DOWN _ [_]) <- nGet b''
  a' <- withServer1 ps $ do
    ("", "", UP _ [_]) <- nGet a
    let loopCreate = do
          -- creates the reply queue on testPort, but fails to send confirmation to testPort2
          BROKER srv2' (NETWORK _) <- runLeft $ acceptContact a 1 bId True invId "alice's connInfo" PQSupportOn SMSubscribe
          unless (testPort2 `isSuffixOf` srv2') $ putStrLn "retrying create" >> threadDelay 200000 >> loopCreate
    loopCreate
    restartAgentA restart a [contactId, bId]
  ("", "", DOWN _ [_, _]) <- nGet a' -- the second connection is from accept
  (n, confId) <- withServer2 ps $ do
    ("", "", UP _ [_]) <- nGet b''
    let loopConfirm n =
          runExceptT (acceptContact a' 1 bId True invId "alice's connInfo" PQSupportOn SMSubscribe) >>= \case
            Right True -> pure n
            Right r -> error $ "unexpected result " <> show r
            Left _ -> putStrLn "retrying accept confirm" >> threadDelay 200000 >> loopConfirm (n + 1)
    n <- loopConfirm 1
    ("", _, A.CONF confId PQSupportOn _ "alice's connInfo") <- get b''
    waitAck b'' aId
    pure (n, confId)
  ("", "", DOWN _ [_]) <- nGet b''
  runRight_ $ allowConnection b'' aId confId "bob's connInfo"
  withServer1 ps $ do
    getUpInfoCon a' [contactId, bId] bId "bob's connInfo"
    get b'' ##> ("", aId, A.CON PQEncOn) -- note that server 2 is down, this event is delivered when HELLO is sent to server 1
    a'' <- restartAgentA restart a' [contactId, bId]
    withServer2 ps $ do
      ("", "", UP _ [_]) <- nGet b''
      runRight_ $ exchangeGreetingsViaProxyMsgId_ False PQEncOn (2 + n) 2 a'' bId b'' aId
      disposeAgentClient a''
      disposeAgentClient b''

getAgentA :: HasTestEnv => IO AgentClient
getAgentA = getSMPAgentClient' 1 agentCfg initAgentServers testDB

getAgentB :: HasTestEnv => IO AgentClient
getAgentB = getSMPAgentClient' 2 agentCfg (initAgentServers {smp = userServers [testSMPServer2]}) testDB2

withServer1 :: HasTestEnv => (ASrvTransport, AStoreType) -> IO a -> IO a
withServer1 ps = withSmpServerStoreLogOn ps testPort . const

withServer2 :: HasTestEnv => (ASrvTransport, AStoreType) -> IO a -> IO a
withServer2 (t, ASType qsType _) = withSmpServerConfigOn t (cfgS2QS qsType) testPort2 . const

testInvitationShortLink :: (HasCallStack, HasTestEnv) => Bool -> AgentClient -> AgentClient -> IO ()
testInvitationShortLink viaProxy a b =
  withAgent 3 agentCfg initAgentServers testDB3 $ \c -> do
    let userData = UserLinkData "some user data"
        newLinkData = UserInvLinkData userData
    (bId, CCLink connReq (Just shortLink)) <- runRight $ A.createConnection a NRMInteractive 1 True True SCMInvitation (Just newLinkData) Nothing CR.IKUsePQ False SMSubscribe
    (_, connData', connReq') <- runRight $ getConnShortLink b 1 shortLink
    strDecode (strEncode shortLink) `shouldBe` Right shortLink
    connReq' `shouldBe` connReq
    linkUserData connData' `shouldBe` userData
    -- same user can get invitation link again
    (_, connData2, connReq2) <- runRight $ getConnShortLink b 1 shortLink
    connReq2 `shouldBe` connReq
    linkUserData connData2 `shouldBe` userData
    -- another user cannot get the same invitation link
    runExceptT (getConnShortLink c 1 shortLink) >>= \case
      Left (SMP _ AUTH) -> pure ()
      r -> liftIO $ expectationFailure ("unexpected result " <> show r)
    runRight $ testJoinConn_ viaProxy True a bId b connReq
    -- invitation link data is removed after the connection is established
    runExceptT (getConnShortLink b 1 shortLink) >>= \case
      Left (SMP _ AUTH) -> pure ()
      r -> liftIO $ expectationFailure ("unexpected result " <> show r)

testJoinConn_ :: Bool -> Bool -> AgentClient -> ConnId -> AgentClient -> ConnectionRequestUri c -> ExceptT AgentErrorType IO ()
testJoinConn_ viaProxy sndSecure a bId b connReq = do
  (aId, _) <- A.prepareConnectionToJoin b 1 True connReq PQSupportOn
  sndSecure' <- A.joinConnection b NRMInteractive 1 aId True connReq "bob's connInfo" PQSupportOn SMSubscribe
  liftIO $ sndSecure' `shouldBe` sndSecure
  ("", _, CONF confId _ "bob's connInfo") <- get a
  allowConnection a bId confId "alice's connInfo"
  get a ##> ("", bId, CON)
  get b ##> ("", aId, INFO "alice's connInfo")
  get b ##> ("", aId, CON)
  liftIO $ checkX25519SndKey b aId
  exchangeGreetingsViaProxy viaProxy a bId b aId

testInvitationShortLinkAsync :: HasCallStack => Bool -> AgentClient -> AgentClient -> IO ()
testInvitationShortLinkAsync viaProxy a b = do
  let userData = UserLinkData "some user data"
      newLinkData = UserInvLinkData userData
  (bId, CCLink connReq (Just shortLink)) <- runRight $ A.createConnection a NRMInteractive 1 True True SCMInvitation (Just newLinkData) Nothing CR.IKUsePQ False SMSubscribe
  (_, connData', connReq') <- runRight $ getConnShortLink b 1 shortLink
  strDecode (strEncode shortLink) `shouldBe` Right shortLink
  connReq' `shouldBe` connReq
  linkUserData connData' `shouldBe` userData
  runRight $ do
    (aId, _) <- A.prepareConnectionToJoin b 1 True connReq PQSupportOn
    A.joinConnectionAsync b "123" False aId True connReq "bob's connInfo" PQSupportOn SMSubscribe
    get b =##> \case ("123", c, JOINED sndSecure) -> c == aId && sndSecure; _ -> False
    ("", _, CONF confId _ "bob's connInfo") <- get a
    allowConnection a bId confId "alice's connInfo"
    get a ##> ("", bId, CON)
    get b ##> ("", aId, INFO "alice's connInfo")
    get b ##> ("", aId, CON)
    exchangeGreetingsViaProxy viaProxy a bId b aId

relayLink1 :: ConnShortLink 'CMContact
relayLink1 = either error id $ strDecode "https://localhost/a#4AkRDmhf64tdRlN406g8lJRg5OCmhD6ynIhi6glOcCM?p=7001&c=LcJUMfVhwD8yxjAiSaDzzGF3-kLG4Uh0Fl_ZIjrRwjI"

relayLink2 :: ConnShortLink 'CMContact
relayLink2 = either error id $ strDecode "https://localhost/a#4AkRDmhf64tdRlN406g8lJRg5OCmhD6ynIhi6glOcCM"

testContactShortLink :: (HasCallStack, HasTestEnv) => Bool -> AgentClient -> AgentClient -> IO ()
testContactShortLink viaProxy a b =
  withAgent 3 agentCfg initAgentServers testDB3 $ \c -> do
    let userData = UserLinkData "some user data"
        userCtData = UserContactData {direct = True, owners = [], relays = [], userData, ratchetKeys = Nothing}
        newLinkData = UserContactLinkData userCtData
    (contactId, CCLink connReq0 (Just shortLink)) <- runRight $ A.createConnection a NRMInteractive 1 True True SCMContact (Just newLinkData) Nothing CR.IKPQOn False SMSubscribe
    -- normalize through binary fixed-data encoding (queue mode patch); the extended type has no binary encoding
    Right connReqBin <- pure $ smpDecode (smpEncode (binaryConnReq connReq0))
    let connReq = connReqWithKeys connReqBin Nothing
    (_, ContactLinkData _ userCtData', connReq') <- runRight $ getConnShortLink b 1 shortLink
    strDecode (strEncode shortLink) `shouldBe` Right shortLink
    connReq' `shouldBe` connReq
    userCtData' `shouldBe` userCtData
    -- same user can get contact link again
    (_, ContactLinkData _ userCtData2, connReq2) <- runRight $ getConnShortLink b 1 shortLink
    connReq2 `shouldBe` connReq
    userCtData2 `shouldBe` userCtData
    -- another user can get the same contact link
    (_, ContactLinkData _ userCtData3, connReq3) <- runRight $ getConnShortLink c 1 shortLink
    connReq3 `shouldBe` connReq
    userCtData3 `shouldBe` userCtData
    runRight $ do
      (aId, sndSecure) <- joinConnection b 1 True connReq "bob's connInfo" SMSubscribe
      liftIO $ sndSecure `shouldBe` False
      ("", _, REQ invId _ "bob's connInfo") <- get a
      (bId, _) <- A.prepareConnectionToAccept a 1 True invId PQSupportOn
      sndSecure' <- acceptContact a 1 bId True invId "alice's connInfo" PQSupportOn SMSubscribe
      liftIO $ sndSecure' `shouldBe` True
      ("", _, CONF confId  _ "alice's connInfo") <- get b
      allowConnection b aId confId "bob's connInfo"
      get a ##> ("", bId, INFO "bob's connInfo")
      get a ##> ("", bId, CON)
      get b ##> ("", aId, CON)
      exchangeGreetingsViaProxy viaProxy a bId b aId
    -- update user data
    let updatedData = UserLinkData "updated user data"
        updatedCtData = UserContactData {direct = False, owners = [], relays = [relayLink1, relayLink2], userData = updatedData, ratchetKeys = Nothing}
        userLinkData' = UserContactLinkData updatedCtData
    shortLink' <- runRight $ setConnShortLink a contactId SCMContact userLinkData' Nothing
    shortLink' `shouldBe` shortLink
    (_, ContactLinkData _ updatedCtData', connReq4) <- runRight $ getConnShortLink c 1 shortLink
    connReq4 `shouldBe` connReq
    updatedCtData' `shouldBe` updatedCtData
    -- one more time
    shortLink2 <- runRight $ setConnShortLink a contactId SCMContact userLinkData' Nothing
    shortLink2 `shouldBe` shortLink
    -- delete short link
    runRight_ $ deleteConnShortLink a NRMInteractive contactId SCMContact
    Left (SMP _ AUTH) <- runExceptT $ getConnShortLink c 1 shortLink
    pure ()

testAddContactShortLink :: (HasCallStack, HasTestEnv) => Bool -> AgentClient -> AgentClient -> IO ()
testAddContactShortLink viaProxy a b =
  withAgent 3 agentCfg initAgentServers testDB3 $ \c -> do
    (contactId, CCLink connReq0 Nothing) <- runRight $ A.createConnection a NRMInteractive 1 True True SCMContact Nothing Nothing CR.IKPQOn False SMSubscribe
    -- normalize through binary fixed-data encoding (queue mode patch); the extended type has no binary encoding
    Right connReqBin <- pure $ smpDecode (smpEncode (binaryConnReq connReq0))
    let connReq = connReqWithKeys connReqBin Nothing
    let userData = UserLinkData "some user data"
        userCtData = UserContactData {direct = True, owners = [], relays = [], userData, ratchetKeys = Nothing}
        newLinkData = UserContactLinkData userCtData
    shortLink <- runRight $ setConnShortLink a contactId SCMContact newLinkData Nothing
    (_, ContactLinkData _ userCtData', connReq') <- runRight $ getConnShortLink b 1 shortLink
    strDecode (strEncode shortLink) `shouldBe` Right shortLink
    connReq' `shouldBe` connReq
    userCtData' `shouldBe` userCtData
    -- same user can get contact link again
    (_, ContactLinkData _ userCtData2, connReq2) <- runRight $ getConnShortLink b 1 shortLink
    connReq2 `shouldBe` connReq
    userCtData2 `shouldBe` userCtData
    -- another user can get the same contact link
    (_, ContactLinkData _ userCtData3, connReq3) <- runRight $ getConnShortLink c 1 shortLink
    connReq3 `shouldBe` connReq
    userCtData3 `shouldBe` userCtData
    runRight $ do
      (aId, sndSecure) <- joinConnection b 1 True connReq "bob's connInfo" SMSubscribe
      liftIO $ sndSecure `shouldBe` False
      ("", _, REQ invId _ "bob's connInfo") <- get a
      (bId, _) <- A.prepareConnectionToAccept a 1 True invId PQSupportOn
      sndSecure' <- acceptContact a 1 bId True invId "alice's connInfo" PQSupportOn SMSubscribe
      liftIO $ sndSecure' `shouldBe` True
      ("", _, CONF confId  _ "alice's connInfo") <- get b
      allowConnection b aId confId "bob's connInfo"
      get a ##> ("", bId, INFO "bob's connInfo")
      get a ##> ("", bId, CON)
      get b ##> ("", aId, CON)
      exchangeGreetingsViaProxy viaProxy a bId b aId
    -- update user data
    let updatedData = UserLinkData "updated user data"
        updatedCtData = UserContactData {direct = False, owners = [], relays = [relayLink1, relayLink2], userData = updatedData, ratchetKeys = Nothing}
        userLinkData' = UserContactLinkData updatedCtData
    shortLink' <- runRight $ setConnShortLink a contactId SCMContact userLinkData' Nothing
    shortLink' `shouldBe` shortLink
    (_, ContactLinkData _ updatedCtData', connReq4) <- runRight $ getConnShortLink c 1 shortLink
    connReq4 `shouldBe` connReq
    updatedCtData' `shouldBe` updatedCtData

testInvitationShortLinkRestart :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testInvitationShortLinkRestart ps = withAgentClients2 $ \a b -> do
  let userData = UserLinkData "some user data"
      newLinkData = UserInvLinkData userData
  (bId, CCLink connReq (Just shortLink)) <- withSmpServer ps $
    runRight $ A.createConnection a NRMInteractive 1 True True SCMInvitation (Just newLinkData) Nothing CR.IKUsePQ False SMOnlyCreate
  waitDisconnected a
  withSmpServer ps $ do
    runRight_ $ subscribeConnection a bId
    (_, connData', connReq') <- runRight $ getConnShortLink b 1 shortLink
    strDecode (strEncode shortLink) `shouldBe` Right shortLink
    connReq' `shouldBe` connReq
    linkUserData connData' `shouldBe` userData

testContactShortLinkRestart :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testContactShortLinkRestart ps = withAgentClients2 $ \a b -> do
  let userData = UserLinkData "some user data"
      userCtData = UserContactData {direct = True, owners = [], relays = [], userData, ratchetKeys = Nothing}
      newLinkData = UserContactLinkData userCtData
  (contactId, CCLink connReq0 (Just shortLink)) <- withSmpServer ps $
    runRight $ A.createConnection a NRMInteractive 1 True True SCMContact (Just newLinkData) Nothing CR.IKPQOn False SMOnlyCreate
  waitDisconnected a
  Right connReq <- pure $ smpDecode (smpEncode (binaryConnReq connReq0))
  let updatedData = UserLinkData "updated user data"
      updatedCtData = UserContactData {direct = False, owners = [], relays = [relayLink1, relayLink2], userData = updatedData, ratchetKeys = Nothing}
      updatedLinkData = UserContactLinkData updatedCtData
  withSmpServer ps $ do
    (fd', ContactLinkData _ userCtData', _) <- runRight $ getConnShortLink b 1 shortLink
    strDecode (strEncode shortLink) `shouldBe` Right shortLink
    linkConnReq fd' `shouldBe` connReq
    userCtData' `shouldBe` userCtData
    -- update user data
    shortLink' <- runRight $ setConnShortLink a contactId SCMContact updatedLinkData Nothing
    shortLink' `shouldBe` shortLink
  waitDisconnected b
  withSmpServer ps $ do
    (fd4, ContactLinkData _ updatedCtData', _) <- runRight $ getConnShortLink b 1 shortLink
    linkConnReq fd4 `shouldBe` connReq
    updatedCtData' `shouldBe` updatedCtData

testAddContactShortLinkRestart :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testAddContactShortLinkRestart ps = withAgentClients2 $ \a b -> do
  let userData = UserLinkData "some user data"
      userCtData = UserContactData {direct = True, owners = [], relays = [], userData, ratchetKeys = Nothing}
      newLinkData = UserContactLinkData userCtData
  ((contactId, CCLink connReq0 Nothing), shortLink) <- withSmpServer ps $ runRight $ do
    r@(contactId, _) <- A.createConnection a NRMInteractive 1 True True SCMContact Nothing Nothing CR.IKPQOn False SMOnlyCreate
    (r,) <$> setConnShortLink a contactId SCMContact newLinkData Nothing
  waitDisconnected a
  Right connReq <- pure $ smpDecode (smpEncode (binaryConnReq connReq0))
  let updatedData = UserLinkData "updated user data"
      updatedCtData = UserContactData {direct = False, owners = [], relays = [relayLink1, relayLink2], userData = updatedData, ratchetKeys = Nothing}
      updatedLinkData = UserContactLinkData updatedCtData
  withSmpServer ps $ do
    (fd', ContactLinkData _  userCtData', _) <- runRight $ getConnShortLink b 1 shortLink
    strDecode (strEncode shortLink) `shouldBe` Right shortLink
    linkConnReq fd' `shouldBe` connReq
    userCtData' `shouldBe` userCtData
    -- update user data
    shortLink' <- runRight $ setConnShortLink a contactId SCMContact updatedLinkData Nothing
    shortLink' `shouldBe` shortLink
  waitDisconnected b
  withSmpServer ps $ do
    (fd4, ContactLinkData _ updatedCtData', _) <- runRight $ getConnShortLink b 1 shortLink
    linkConnReq fd4 `shouldBe` connReq
    updatedCtData' `shouldBe` updatedCtData

testOldContactQueueShortLink :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testOldContactQueueShortLink ps@(_, msType) = withAgentClients2 $ \a b -> do
  (contactId, CCLink connReq Nothing) <- withSmpServer ps $ runRight $
    A.createConnection a NRMInteractive 1 True True SCMContact Nothing Nothing CR.IKPQOn False SMOnlyCreate
  waitDisconnected a
  -- make it an "old" queue
  let updateStoreLog f = replaceSubstringInFile f " queue_mode=C" ""
#if defined(dbServerPostgres)
      updateDbStore :: PostgresQueueStore s -> IO ()
      updateDbStore st = do
        let AgentClient {agentEnv = Env {store}} = a
        Right (SomeConn _ (ContactConnection _ RcvQueue {rcvId})) <- withTransaction store (`getConn` contactId)
        Right 1 <- runExceptT $ withDB' "test" st $ \db -> PSQL.execute db "UPDATE msg_queues SET queue_mode = ? WHERE recipient_id = ?" (Nothing :: Maybe QueueMode, rcvId)
        pure ()
#endif
  () <- case testServerStoreConfig msType of
    ASSCfg _ _ (SSCMemory sp_) -> mapM_ (\StorePaths {storeLogFile} -> updateStoreLog storeLogFile) sp_
#if defined(dbServerPostgres)
    ASSCfg _ _ (SSCDatabase storeCfg) -> do
      st :: PostgresQueueStore PostgresQueue <- newQueueStore @PostgresQueue storeCfg
      updateDbStore st
      closeQueueStore @PostgresQueue st
#endif

  withSmpServer ps $ do
    let userData = UserLinkData "some user data"
        userCtData = UserContactData {direct = True, owners = [], relays = [], userData, ratchetKeys = Nothing}
        userLinkData = UserContactLinkData userCtData
    shortLink <- runRight $ setConnShortLink a contactId SCMContact userLinkData Nothing
    (FixedLinkData {linkConnReq = connReq'}, ContactLinkData _ userCtData', _) <- runRight $ getConnShortLink b 1 shortLink
    strDecode (strEncode shortLink) `shouldBe` Right shortLink
    connReq' `shouldBe` binaryConnReq connReq
    userCtData' `shouldBe` userCtData
    -- update user data
    let updatedData = UserLinkData "updated user data"
        updatedCtData = UserContactData {direct = False, owners = [], relays = [relayLink1, relayLink2], userData = updatedData, ratchetKeys = Nothing}
        userLinkData' = UserContactLinkData updatedCtData
    shortLink' <- runRight $ setConnShortLink a contactId SCMContact userLinkData' Nothing
    shortLink' `shouldBe` shortLink
    -- check updated
    (FixedLinkData {linkConnReq = connReq''}, ContactLinkData _ updatedCtData', _) <- runRight $ getConnShortLink b 1 shortLink
    connReq'' `shouldBe` binaryConnReq connReq
    updatedCtData' `shouldBe` updatedCtData

replaceSubstringInFile :: FilePath -> T.Text -> T.Text -> IO ()
replaceSubstringInFile filePath oldText newText = do
  content <- T.readFile filePath
  let newContent = T.replace oldText newText content
  T.writeFile filePath newContent

testPrepareCreateConnectionLink :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testPrepareCreateConnectionLink ps = withSmpServer ps $ withAgentClients2 $ \a b -> do
  let userData = UserLinkData "test user data"
      userCtData = UserContactData {direct = True, owners = [], relays = [], userData, ratchetKeys = Nothing}
      userLinkData = UserContactLinkData userCtData
  g <- C.newRandom
  rootKey <- atomically $ C.generateKeyPair g
  linkEntId <- atomically $ C.randomBytes 32 g
  runRight $ do
    (ccLink@(CCLink connReq (Just shortLink)), preparedParams) <-
      A.prepareConnectionLink a 1 rootKey linkEntId True Nothing CR.IKPQOn False Nothing
    liftIO $ strDecode (strEncode shortLink) `shouldBe` Right shortLink
    _ <- A.createConnectionForLink a NRMInteractive 1 True ccLink preparedParams userLinkData SMSubscribe
    (FixedLinkData {linkEntityId}, ContactLinkData _ userCtData', connReq') <- getConnShortLink b 1 shortLink
    liftIO $ Just linkEntId `shouldBe` linkEntityId
    Right connReqBin <- pure $ smpDecode (smpEncode (binaryConnReq connReq))
    let connReqDecoded = connReqWithKeys connReqBin Nothing
    liftIO $ connReq' `shouldBe` connReqDecoded
    liftIO $ userCtData' `shouldBe` userCtData
    (bId, sndSecure) <- joinConnection b 1 True connReq' "bob's connInfo" SMSubscribe
    liftIO $ sndSecure `shouldBe` False
    ("", _, REQ invId _ "bob's connInfo") <- get a
    (aId, _) <- A.prepareConnectionToAccept a 1 True invId PQSupportOn
    sndSecure' <- acceptContact a 1 aId True invId "alice's connInfo" PQSupportOn SMSubscribe
    liftIO $ sndSecure' `shouldBe` True
    ("", _, CONF confId _ "alice's connInfo") <- get b
    allowConnection b bId confId "bob's connInfo"
    get a ##> ("", aId, INFO "bob's connInfo")
    get a ##> ("", aId, CON)
    get b ##> ("", bId, CON)
    exchangeGreetings a aId b bId

testPrepareCreateInvitationLink :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testPrepareCreateInvitationLink ps = withSmpServer ps $ withAgentClients2 $ \a b -> do
  let userData = UserLinkData "test user data"
  runRight_ $ do
    (preparedReq, preparedParams@PreparedLinkParams {plpLinkKey}) <- A.prepareInvitationLink a 1 CR.IKPQOn Nothing
    (bId, CCLink connReq (Just shortLink@(CSLInvitation _ _ _ linkKey))) <- A.createInvitationForLink a NRMInteractive 1 True preparedReq preparedParams (UserInvLinkData userData) SMSubscribe
    liftIO $ linkKey `shouldBe` plpLinkKey
    (_, connData', connReq') <- getConnShortLink b 1 shortLink
    liftIO $ connReq' `shouldBe` preparedReq
    liftIO $ connReq `shouldNotBe` preparedReq
    liftIO $ linkUserData connData' `shouldBe` userData
    testJoinConn_ False True a bId b connReq

testPrepareInvitationLinkTooLarge :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testPrepareInvitationLinkTooLarge ps = withSmpServer ps $ withAgent 1 agentCfg initAgentServers testDB $ \a -> do
  runRight_ $ do
    (preparedReq, preparedParams) <- A.prepareInvitationLink a 1 CR.IKPQOn Nothing
    Left (A.CMD LARGE _) <- tryError $ A.createInvitationForLink a NRMInteractive 1 True preparedReq preparedParams (UserInvLinkData $ UserLinkData $ B.replicate 14000 'a') SMSubscribe
    pure ()
  withTransaction (store $ agentEnv a) getConnIds `shouldReturn` []

testPrepareContactLinkTooLarge :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testPrepareContactLinkTooLarge ps = withSmpServer ps $ withAgent 1 agentCfg initAgentServers testDB $ \a -> do
  let userCtData = UserContactData {direct = True, owners = [], relays = [], userData = UserLinkData $ B.replicate 14000 'a', ratchetKeys = Nothing}
  g <- C.newRandom
  rootKey <- atomically $ C.generateKeyPair g
  linkEntId <- atomically $ C.randomBytes 32 g
  runRight_ $ do
    (ccLink, preparedParams) <- A.prepareConnectionLink a 1 rootKey linkEntId True Nothing CR.IKPQOn True Nothing
    Left (A.CMD LARGE _) <- tryError $ A.createConnectionForLink a NRMInteractive 1 True ccLink preparedParams (UserContactLinkData userCtData) SMSubscribe
    pure ()
  withTransaction (store $ agentEnv a) getConnIds `shouldReturn` []

testPrepareConnShortLink :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testPrepareConnShortLink ps = withSmpServer ps $ withAgentClients2 $ \a b -> do
  let userCtData = UserContactData {direct = True, owners = [], relays = [], userData = UserLinkData "test user data", ratchetKeys = Nothing}
  runRight_ $ do
    (contactId, CCLink _ Nothing) <- A.createConnection a NRMInteractive 1 True True SCMContact Nothing Nothing CR.IKPQOn False SMSubscribe
    shortLink <- A.prepareConnShortLink a contactId Nothing
    shortLink' <- A.prepareConnShortLink a contactId Nothing
    liftIO $ shortLink' `shouldBe` shortLink
    shortLink'' <- A.setConnShortLink a NRMInteractive contactId SCMContact (UserContactLinkData userCtData) Nothing False Nothing
    liftIO $ shortLink'' `shouldBe` shortLink
    (_, ContactLinkData _ userCtData', connReq) <- getConnShortLink b 1 shortLink
    liftIO $ userCtData' `shouldBe` userCtData
    (aId, sndSecure) <- joinConnection b 1 True connReq "bob's connInfo" SMSubscribe
    liftIO $ sndSecure `shouldBe` False
    ("", _, REQ invId _ "bob's connInfo") <- get a
    (bId, _) <- A.prepareConnectionToAccept a 1 True invId PQSupportOn
    sndSecure' <- acceptContact a 1 bId True invId "alice's connInfo" PQSupportOn SMSubscribe
    liftIO $ sndSecure' `shouldBe` True
    ("", _, CONF confId _ "alice's connInfo") <- get b
    allowConnection b aId confId "bob's connInfo"
    get a ##> ("", bId, INFO "bob's connInfo")
    get a ##> ("", bId, CON)
    get b ##> ("", aId, CON)
    exchangeGreetings a bId b aId

connReqWithKeys :: BinaryConnectionRequestUri m -> Maybe AddressRatchetKeys -> ConnectionRequestUri m
connReqWithKeys cr rk = case cr of
  BCRInvitationUri crData e2eParams -> CRInvitationUri crData e2eParams
  BCRContactUri crData -> CRContactUri crData rk

testIncreaseConnAgentVersion :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testIncreaseConnAgentVersion ps = do
  alice <- getSMPAgentClient' 1 agentCfg {smpAgentVRange = mkVersionRange 6 7} initAgentServers testDB
  bob <- getSMPAgentClient' 2 agentCfg {smpAgentVRange = mkVersionRange 6 7} initAgentServers testDB2
  withSmpServerStoreMsgLogOn ps testPort $ \_ -> do
    (aliceId, bobId) <- runRight $ do
      (aliceId, bobId) <- makeConnection_ PQSupportOff alice bob
      exchangeGreetingsMsgId_ PQEncOff 2 alice bobId bob aliceId
      checkVersion alice bobId 7
      checkVersion bob aliceId 7
      pure (aliceId, bobId)

    -- version doesn't increase if incompatible

    disposeAgentClient alice
    threadDelay 250000
    alice2 <- getSMPAgentClient' 3 agentCfg {smpAgentVRange = mkVersionRange 6 8} initAgentServers testDB

    runRight_ $ do
      subscribeConnection alice2 bobId
      exchangeGreetingsMsgId_ PQEncOff 4 alice2 bobId bob aliceId
      checkVersion alice2 bobId 7
      checkVersion bob aliceId 7

    -- version increases if compatible

    disposeAgentClient bob
    threadDelay 250000
    bob2 <- getSMPAgentClient' 4 agentCfg {smpAgentVRange = mkVersionRange 6 8} initAgentServers testDB2

    runRight_ $ do
      subscribeConnection bob2 aliceId
      exchangeGreetingsMsgId_ PQEncOff 6 alice2 bobId bob2 aliceId
      checkVersion alice2 bobId 8
      checkVersion bob2 aliceId 8

    -- version doesn't decrease, even if incompatible

    disposeAgentClient alice2
    threadDelay 250000
    alice3 <- getSMPAgentClient' 5 agentCfg {smpAgentVRange = mkVersionRange 7 7} initAgentServers testDB

    runRight_ $ do
      subscribeConnection alice3 bobId
      exchangeGreetingsMsgId_ PQEncOff 8 alice3 bobId bob2 aliceId
      checkVersion alice3 bobId 8
      checkVersion bob2 aliceId 8

    disposeAgentClient bob2
    threadDelay 250000
    bob3 <- getSMPAgentClient' 6 agentCfg {smpAgentVRange = mkVersionRange 6 6} initAgentServers testDB2

    runRight_ $ do
      subscribeConnection bob3 aliceId
      exchangeGreetingsMsgId_ PQEncOff 10 alice3 bobId bob3 aliceId
      checkVersion alice3 bobId 8
      checkVersion bob3 aliceId 8
    disposeAgentClient alice3
    disposeAgentClient bob3

checkVersion :: HasCallStack => AgentClient -> ConnId -> Word16 -> ExceptT AgentErrorType IO ()
checkVersion c connId v = do
  ConnectionStats {connAgentVersion} <- getConnectionServers c connId
  liftIO $ connAgentVersion `shouldBe` VersionSMPA v

testIncreaseConnAgentVersionMaxCompatible :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testIncreaseConnAgentVersionMaxCompatible ps = do
  alice <- getSMPAgentClient' 1 agentCfg {smpAgentVRange = mkVersionRange 6 7} initAgentServers testDB
  bob <- getSMPAgentClient' 2 agentCfg {smpAgentVRange = mkVersionRange 6 7} initAgentServers testDB2
  withSmpServerStoreMsgLogOn ps testPort $ \_ -> do
    (aliceId, bobId) <- runRight $ do
      (aliceId, bobId) <- makeConnection_ PQSupportOff alice bob
      exchangeGreetingsMsgId_ PQEncOff 2 alice bobId bob aliceId
      checkVersion alice bobId 7
      checkVersion bob aliceId 7
      pure (aliceId, bobId)

    -- version increases to max compatible

    disposeAgentClient alice
    threadDelay 250000
    alice2 <- getSMPAgentClient' 3 agentCfg {smpAgentVRange = mkVersionRange 6 8} initAgentServers testDB
    disposeAgentClient bob
    threadDelay 250000
    bob2 <- getSMPAgentClient' 4 agentCfg {smpAgentVRange = supportedSMPAgentVRange} initAgentServers testDB2

    runRight_ $ do
      subscribeConnection alice2 bobId
      subscribeConnection bob2 aliceId
      exchangeGreetingsMsgId_ PQEncOff 4 alice2 bobId bob2 aliceId
      checkVersion alice2 bobId 8
      checkVersion bob2 aliceId 8
    disposeAgentClient alice2
    disposeAgentClient bob2

testIncreaseConnAgentVersionStartDifferentVersion :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testIncreaseConnAgentVersionStartDifferentVersion ps = do
  alice <- getSMPAgentClient' 1 agentCfg {smpAgentVRange = mkVersionRange 6 7} initAgentServers testDB
  bob <- getSMPAgentClient' 2 agentCfg {smpAgentVRange = mkVersionRange 6 8} initAgentServers testDB2
  withSmpServerStoreMsgLogOn ps testPort $ \_ -> do
    (aliceId, bobId) <- runRight $ do
      (aliceId, bobId) <- makeConnection_ PQSupportOff alice bob
      exchangeGreetingsMsgId_ PQEncOff 2 alice bobId bob aliceId
      checkVersion alice bobId 7
      checkVersion bob aliceId 7
      pure (aliceId, bobId)

    -- version increases to max compatible

    disposeAgentClient alice
    threadDelay 250000
    alice2 <- getSMPAgentClient' 3 agentCfg {smpAgentVRange = mkVersionRange 6 8} initAgentServers testDB

    runRight_ $ do
      subscribeConnection alice2 bobId
      exchangeGreetingsMsgId_ PQEncOff 4 alice2 bobId bob aliceId
      checkVersion alice2 bobId 8
      checkVersion bob aliceId 8
    disposeAgentClient alice2
    disposeAgentClient bob

testDeliverClientRestart :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testDeliverClientRestart ps = do
  alice <- getSMPAgentClient' 1 agentCfg initAgentServers testDB
  bob <- getSMPAgentClient' 2 agentCfg initAgentServers testDB2

  (aliceId, bobId) <- withSmpServerStoreMsgLogOn ps testPort $ \_ -> do
    runRight $ do
      (aliceId, bobId) <- makeConnection alice bob
      exchangeGreetings alice bobId bob aliceId
      pure (aliceId, bobId)

  ("", "", DOWN _ _) <- nGet alice
  ("", "", DOWN _ _) <- nGet bob

  4 <- runRight $ sendMessage bob aliceId SMP.noMsgFlags "hello"

  disposeAgentClient bob

  bob2 <- getSMPAgentClient' 3 agentCfg initAgentServers testDB2

  withSmpServerStoreMsgLogOn ps testPort $ \_ -> do
    runRight_ $ do
      ("", "", UP _ _) <- nGet alice

      subscribeConnection bob2 aliceId

      get bob2 ##> ("", aliceId, SENT 4)
      get alice =##> \case ("", c, Msg "hello") -> c == bobId; _ -> False
  disposeAgentClient alice
  disposeAgentClient bob2

testDuplicateMessage :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testDuplicateMessage ps = do
  alice <- getSMPAgentClient' 1 agentCfg initAgentServers testDB
  bob <- getSMPAgentClient' 2 agentCfg initAgentServers testDB2
  (aliceId, bobId, bob1) <- withSmpServerStoreMsgLogOn ps testPort $ \_ -> do
    (aliceId, bobId) <- runRight $ makeConnection alice bob
    runRight_ $ do
      2 <- sendMessage alice bobId SMP.noMsgFlags "hello"
      get alice ##> ("", bobId, SENT 2)
      get bob =##> \case ("", c, Msg "hello") -> c == aliceId; _ -> False
    disposeAgentClient bob
    threadDelay 250000

    -- if the agent user did not send ACK, the message will be delivered again
    bob1 <- getSMPAgentClient' 3 agentCfg initAgentServers testDB2
    runRight_ $ do
      subscribeConnection bob1 aliceId
      get bob1 =##> \case ("", c, Msg "hello") -> c == aliceId; _ -> False
      ackMessage bob1 aliceId 2 Nothing
      3 <- sendMessage alice bobId SMP.noMsgFlags "hello 2"
      get alice ##> ("", bobId, SENT 3)
      get bob1 =##> \case ("", c, Msg "hello 2") -> c == aliceId; _ -> False

    pure (aliceId, bobId, bob1)

  nGet alice =##> \case ("", "", DOWN _ [c]) -> c == bobId; _ -> False
  nGet bob1 =##> \case ("", "", DOWN _ [c]) -> c == aliceId; _ -> False
  -- commenting two lines below and uncommenting further two lines would also runRight_,
  -- it is the scenario tested above, when the message was not acknowledged by the user
  threadDelay 200000
  Left (BROKER _ (NETWORK _)) <- runExceptT $ ackMessage bob1 aliceId 3 Nothing

  disposeAgentClient alice
  disposeAgentClient bob1
  threadDelay 250000

  alice2 <- getSMPAgentClient' 4 agentCfg initAgentServers testDB
  bob2 <- getSMPAgentClient' 5 agentCfg initAgentServers testDB2

  withSmpServerStoreMsgLogOn ps testPort $ \_ -> do
    runRight_ $ do
      subscribeConnection bob2 aliceId
      subscribeConnection alice2 bobId
      -- get bob2 =##> \case ("", c, Msg "hello 2") -> c == aliceId; _ -> False
      -- ackMessage bob2 aliceId 5 Nothing
      -- message 2 is not delivered again, even though it was delivered to the agent
      4 <- sendMessage alice2 bobId SMP.noMsgFlags "hello 3"
      get alice2 ##> ("", bobId, SENT 4)
      get bob2 =##> \case ("", c, Msg "hello 3") -> c == aliceId; _ -> False
  disposeAgentClient alice2
  disposeAgentClient bob2

testDuplicateMessageAfterSent :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testDuplicateMessageAfterSent ps = do
  alice <- getSMPAgentClient' 1 agentCfg initAgentServers testDB
  bob <- getSMPAgentClient' 2 agentCfg initAgentServers testDB2
  withSmpServerStoreMsgLogOn ps testPort $ \_ -> do
    (aliceId, bobId) <- runRight $ makeConnection alice bob
    runRight_ $ do
      2 <- sendMessage alice bobId SMP.noMsgFlags "hello"
      get alice ##> ("", bobId, SENT 2)
      get bob =##> \case ("", c, MSG MsgMeta {integrity = MsgOk, recipient = (2, _), pqEncryption = PQEncOn, redelivered = False} _ "hello") -> c == aliceId; _ -> False
      3 <- sendMessage bob aliceId SMP.noMsgFlags "hello too"
      get bob ##> ("", aliceId, SENT 3)
      liftIO $ waitDeleted (sndDeliveries bob) (aliceId, 3)
    disposeAgentClient bob
    threadDelay 250000
    bob1 <- getSMPAgentClient' 3 agentCfg initAgentServers testDB2
    runRight_ $ do
      subscribeConnection bob1 aliceId
      get bob1 =##> \case ("", c, MSG MsgMeta {integrity = MsgOk, recipient = (2, _), pqEncryption = PQEncOn, redelivered = True} _ "hello") -> c == aliceId; _ -> False
      ackMessage bob1 aliceId 2 Nothing
    disposeAgentClient bob1
  disposeAgentClient alice

testAckDeletedMessage :: (HasCallStack, HasTestEnv) => IO ()
testAckDeletedMessage =
  withAgentClients2 $ \alice bob -> runRight_ $ do
    (aliceId, bobId) <- makeConnection alice bob
    2 <- sendMessage alice bobId SMP.noMsgFlags "hello"
    get alice ##> ("", bobId, SENT 2)
    get bob =##> \case ("", c, Msg "hello") -> c == aliceId; _ -> False
    ackMessage bob aliceId 2 Nothing
    ackMessage bob aliceId 2 Nothing
    ackMessageAsync bob "1" aliceId 2 Nothing
    liftIO $ noMessages bob "nothing else should be delivered to bob"

testSkippedMessages :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testSkippedMessages (t, msType) = do
  alice <- getSMPAgentClient' 1 agentCfg initAgentServers testDB
  bob <- getSMPAgentClient' 2 agentCfg initAgentServers testDB2
  (aliceId, bobId) <- withSmpServerConfigOn t cfg' testPort $ \_ -> do
    (aliceId, bobId) <- runRight $ makeConnection alice bob
    runRight_ $ do
      2 <- sendMessage alice bobId SMP.noMsgFlags "hello"
      get alice ##> ("", bobId, SENT 2)
      get bob =##> \case ("", c, Msg "hello") -> c == aliceId; _ -> False
      ackMessage bob aliceId 2 Nothing

    disposeAgentClient bob

    runRight_ $ do
      3 <- sendMessage alice bobId SMP.noMsgFlags "hello 2"
      get alice ##> ("", bobId, SENT 3)
      4 <- sendMessage alice bobId SMP.noMsgFlags "hello 3"
      get alice ##> ("", bobId, SENT 4)
      5 <- sendMessage alice bobId SMP.noMsgFlags "hello 4"
      get alice ##> ("", bobId, SENT 5)

    pure (aliceId, bobId)

  nGet alice =##> \case ("", "", DOWN _ [c]) -> c == bobId; _ -> False
  threadDelay 200000

  disposeAgentClient alice

  alice2 <- getSMPAgentClient' 3 agentCfg initAgentServers testDB
  bob2 <- getSMPAgentClient' 4 agentCfg initAgentServers testDB2

  withSmpServerConfigOn t cfg' testPort $ \_ -> do
    runRight_ $ do
      subscribeConnection bob2 aliceId
      subscribeConnection alice2 bobId

      6 <- sendMessage alice2 bobId SMP.noMsgFlags "hello 5"
      get alice2 ##> ("", bobId, SENT 6)
      get bob2 =##> \case ("", c, MSG MsgMeta {integrity = MsgError {errorInfo = MsgSkipped {fromMsgId = 3, toMsgId = 5}}} _ "hello 5") -> c == aliceId; _ -> False
      ackMessage bob2 aliceId 3 Nothing

      7 <- sendMessage alice2 bobId SMP.noMsgFlags "hello 6"
      get alice2 ##> ("", bobId, SENT 7)
      get bob2 =##> \case ("", c, Msg "hello 6") -> c == aliceId; _ -> False
      ackMessage bob2 aliceId 4 Nothing
  disposeAgentClient alice2
  disposeAgentClient bob2
  where
    cfg' = withServerCfg (cfgMS msType) $ \cfg_ -> ASrvCfg SQSMemory SMSMemory cfg_ {serverStoreCfg = SSCMemory $ Just $ StorePaths testStoreLogFile Nothing}

testDeliveryAfterSubscriptionError :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testDeliveryAfterSubscriptionError ps = do
  (aId, bId) <- withAgentClients2 $ \a b -> do
    (aId, bId) <- withSmpServerStoreLogOn ps testPort $ \_ -> runRight $ makeConnection a b
    nGet a =##> \case ("", "", DOWN _ [c]) -> c == bId; _ -> False
    nGet b =##> \case ("", "", DOWN _ [c]) -> c == aId; _ -> False
    2 <- runRight $ sendMessage a bId SMP.noMsgFlags "hello"
    liftIO $ noMessages b "not delivered"
    pure (aId, bId)

  withAgentClients2 $ \a b -> do
    Left (BROKER _ (NETWORK _)) <- runExceptT $ subscribeConnection a bId
    Left (BROKER _ (NETWORK _)) <- runExceptT $ subscribeConnection b aId
    withSmpServerStoreLogOn ps testPort $ \_ -> runRight $ do
      withUP a bId $ \case ("", c, SENT 2) -> c == bId; _ -> False
      withUP b aId $ \case ("", c, Msg "hello") -> c == aId; _ -> False
      ackMessage b aId 2 Nothing

testMsgDeliveryQuotaExceeded :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testMsgDeliveryQuotaExceeded ps =
  withAgentClients2 $ \a b -> withSmpServerStoreLogOn ps testPort $ \_ -> runRight_ $ do
    (aId, bId) <- makeConnection a b
    (aId', bId') <- makeConnection a b
    forM_ ([1 .. 4] :: [Int]) $ \i -> do
      mId <- sendMessage a bId SMP.noMsgFlags $ "message " <> bshow i
      get a =##> \case ("", c, SENT mId') -> bId == c && mId == mId'; _ -> False
    6 <- sendMessage a bId SMP.noMsgFlags "over quota"
    pGet' a False =##> \case ("", c, AEvt _ (MWARN 6 (SMP _ QUOTA))) -> bId == c; _ -> False
    2 <- sendMessage a bId' SMP.noMsgFlags "hello"
    get a =##> \case ("", c, SENT 2) -> bId' == c; _ -> False
    get b =##> \case ("", c, Msg "message 1") -> aId == c; _ -> False
    get b =##> \case ("", c, Msg "hello") -> aId' == c; _ -> False
    ackMessage b aId' 2 Nothing
    ackMessage b aId 2 Nothing
    get b =##> \case ("", c, Msg "message 2") -> aId == c; _ -> False
    ackMessage b aId 3 Nothing
    get b =##> \case ("", c, Msg "message 3") -> aId == c; _ -> False
    ackMessage b aId 4 Nothing
    get b =##> \case ("", c, Msg "message 4") -> aId == c; _ -> False
    ackMessage b aId 5 Nothing
    get a =##> \case ("", c, QCONT) -> bId == c; _ -> False
    get b =##> \case ("", c, Msg "over quota") -> aId == c; _ -> False
    ackMessage b aId 7 Nothing -- msg 8 was QCONT
    get a =##> \case ("", c, SENT 6) -> bId == c; _ -> False
    liftIO $ concurrently_ (noMessages a "no more events") (noMessages b "no more events")

testExpireMessage :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testExpireMessage ps =
  withAgent 1 agentCfg {messageTimeout = 1.5, messageRetryInterval = fastMessageRetryInterval} initAgentServers testDB $ \a ->
    withAgent 2 agentCfg initAgentServers testDB2 $ \b -> do
      (aId, bId) <- withSmpServerStoreLogOn ps testPort $ \_ -> runRight $ makeConnection a b
      nGet a =##> \case ("", "", DOWN _ [c]) -> c == bId; _ -> False
      nGet b =##> \case ("", "", DOWN _ [c]) -> c == aId; _ -> False
      2 <- runRight $ sendMessage a bId SMP.noMsgFlags "1"
      threadDelay 1500000
      3 <- runRight $ sendMessage a bId SMP.noMsgFlags "2" -- this won't expire
      get a =##> \case ("", c, MERR 2 (BROKER _ e)) -> bId == c && networkOrTimeoutError e; _ -> False
      withSmpServerStoreLogOn ps testPort $ \_ -> runRight_ $ do
        withUP a bId $ \case ("", _, SENT 3) -> True; _ -> False
        withUP b aId $ \case ("", _, MsgErr 2 (MsgSkipped 2 2) "2") -> True; _ -> False
        ackMessage b aId 2 Nothing

testExpireManyMessages :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testExpireManyMessages ps =
  withAgent 1 agentCfg {messageTimeout = 2, messageRetryInterval = fastMessageRetryInterval} initAgentServers testDB $ \a ->
    withAgent 2 agentCfg initAgentServers testDB2 $ \b -> do
      (aId, bId) <- withSmpServerStoreLogOn ps testPort $ \_ -> runRight $ makeConnection a b
      runRight_ $ do
        nGet a =##> \case ("", "", DOWN _ [c]) -> c == bId; _ -> False
        nGet b =##> \case ("", "", DOWN _ [c]) -> c == aId; _ -> False
        2 <- sendMessage a bId SMP.noMsgFlags "1"
        3 <- sendMessage a bId SMP.noMsgFlags "2"
        4 <- sendMessage a bId SMP.noMsgFlags "3"
        liftIO $ threadDelay 2000000
        5 <- sendMessage a bId SMP.noMsgFlags "4" -- this won't expire
        get a =##> \case ("", c, MERR 2 (BROKER _ e)) -> bId == c && networkOrTimeoutError e; _ -> False
        let expected c e = bId == c && networkOrTimeoutError e
        get a >>= \case
          ("", c, MERR 3 (BROKER _ e)) -> do
            liftIO $ expected c e `shouldBe` True
            get a =##> \case ("", c', MERR 4 (BROKER _ e')) -> expected c' e'; ("", c', MERRS [4] (BROKER _ e')) -> expected c' e'; _ -> False
          ("", c, MERRS [3] (BROKER _ e)) -> do
            liftIO $ expected c e `shouldBe` True
            get a =##> \case ("", c', MERR 4 (BROKER _ e')) -> expected c' e'; _ -> False
          ("", c, MERRS [3, 4] (BROKER _ e)) ->
            liftIO $ expected c e `shouldBe` True
          r -> error $ show r
      withSmpServerStoreLogOn ps testPort $ \_ -> runRight_ $ do
        withUP a bId $ \case ("", _, SENT 5) -> True; _ -> False
        withUP b aId $ \case ("", _, MsgErr 2 (MsgSkipped 2 4) "4") -> True; _ -> False
        ackMessage b aId 2 Nothing

withUP :: HasCallStack => AgentClient -> ConnId -> (AEntityTransmission 'AEConn -> Bool) -> ExceptT AgentErrorType IO ()
withUP a bId p =
  liftIO $
    getInAnyOrder
      a
      [ \case ("", "", AEvt SAENone (UP _ [c])) -> c == bId; _ -> False,
        \case (corrId, c, AEvt SAEConn cmd) -> c == bId && p (corrId, c, cmd); _ -> False
      ]

testExpireMessageQuota :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testExpireMessageQuota (t, msType) = withSmpServerConfigOn t cfg' testPort $ \_ -> do
  a <- getSMPAgentClient' 1 agentCfg {quotaExceededTimeout = 1, messageRetryInterval = fastMessageRetryInterval} initAgentServers testDB
  b <- getSMPAgentClient' 2 agentCfg initAgentServers testDB2
  (aId, bId) <- runRight $ do
    (aId, bId) <- makeConnection a b
    liftIO $ threadDelay 500000 >> disposeAgentClient b
    2 <- sendMessage a bId SMP.noMsgFlags "1"
    get a ##> ("", bId, SENT 2)
    3 <- sendMessage a bId SMP.noMsgFlags "2"
    liftIO $ threadDelay 1000000
    4 <- sendMessage a bId SMP.noMsgFlags "3" -- this won't expire
    get a =##> \case ("", c, MERR 3 (SMP _ QUOTA)) -> bId == c; _ -> False
    pure (aId, bId)
  withAgent 3 agentCfg initAgentServers testDB2 $ \b' -> runRight_ $ do
    subscribeConnection b' aId
    get b' =##> \case ("", c, Msg "1") -> c == aId; _ -> False
    ackMessage b' aId 2 Nothing
    liftIO . getInAnyOrder a $
      [ \case ("", c, AEvt SAEConn (SENT 4)) -> c == bId; _ -> False,
        \case ("", c, AEvt SAEConn QCONT) -> c == bId; _ -> False
      ]
    get b' =##> \case ("", c, MsgErr 4 (MsgSkipped 3 3) "3") -> c == aId; _ -> False
    ackMessage b' aId 4 Nothing
  disposeAgentClient a
  where
    cfg' = updateCfg (cfgMS msType) $ \cfg_ -> cfg_ {msgQueueQuota = 1}

testExpireManyMessagesQuota :: HasTestEnv => (ASrvTransport, AStoreType) -> IO ()
testExpireManyMessagesQuota (t, msType) = withSmpServerConfigOn t cfg' testPort $ \_ -> do
  a <- getSMPAgentClient' 1 agentCfg {quotaExceededTimeout = 2, messageRetryInterval = fastMessageRetryInterval} initAgentServers testDB
  b <- getSMPAgentClient' 2 agentCfg initAgentServers testDB2
  (aId, bId) <- runRight $ do
    (aId, bId) <- makeConnection a b
    liftIO $ threadDelay 500000 >> disposeAgentClient b
    2 <- sendMessage a bId SMP.noMsgFlags "1"
    get a ##> ("", bId, SENT 2)
    3 <- sendMessage a bId SMP.noMsgFlags "2"
    4 <- sendMessage a bId SMP.noMsgFlags "3"
    5 <- sendMessage a bId SMP.noMsgFlags "4"
    liftIO $ threadDelay 2000000
    6 <- sendMessage a bId SMP.noMsgFlags "5" -- this won't expire
    get a =##> \case ("", c, MERR 3 (SMP _ QUOTA)) -> bId == c; _ -> False
    get a >>= \case
      ("", c, MERR 4 (SMP _ QUOTA)) -> do
        liftIO $ bId `shouldBe` c
        get a =##> \case ("", c', MERR 5 (SMP _ QUOTA)) -> bId == c'; ("", c', MERRS [5] (SMP _ QUOTA)) -> bId == c'; _ -> False
      ("", c, MERRS [4] (SMP _ QUOTA)) -> do
        liftIO $ bId `shouldBe` c
        get a =##> \case ("", c', MERR 5 (SMP _ QUOTA)) -> bId == c'; _ -> False
      ("", c, MERRS [4, 5] (SMP _ QUOTA)) -> liftIO $ bId `shouldBe` c
      r -> error $ show r
    pure (aId, bId)
  withAgent 3 agentCfg initAgentServers testDB2 $ \b' -> runRight_ $ do
    subscribeConnection b' aId
    get b' =##> \case ("", c, Msg "1") -> c == aId; _ -> False
    ackMessage b' aId 2 Nothing
    liftIO . getInAnyOrder a $
      [ \case ("", c, AEvt SAEConn (SENT 6)) -> c == bId; _ -> False,
        \case ("", c, AEvt SAEConn QCONT) -> c == bId; _ -> False
      ]
    get b' =##> \case ("", c, MsgErr 4 (MsgSkipped 3 5) "5") -> c == aId; _ -> False
    ackMessage b' aId 4 Nothing
  disposeAgentClient a
  where
    cfg' = updateCfg (cfgMS msType) $ \cfg_ -> cfg_ {msgQueueQuota = 1}

testExpireMessageBeforeQCONT :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testExpireMessageBeforeQCONT (t, msType) = withSmpServerConfigOn t cfg' testPort $ \_ -> do
  a <- getSMPAgentClient' 1 agentCfg {quotaExceededTimeout = 1, messageRetryInterval = fastMessageRetryInterval} initAgentServers testDB
  b <- getSMPAgentClient' 2 agentCfg initAgentServers testDB2
  (aId, bId) <- runRight $ do
    (aId, bId) <- makeConnection a b
    liftIO $ threadDelay 500000 >> disposeAgentClient b
    2 <- sendMessage a bId SMP.noMsgFlags "1"
    get a ##> ("", bId, SENT 2)
    3 <- sendMessage a bId SMP.noMsgFlags "2"
    get a =##> \case ("", c, MERR 3 (SMP _ QUOTA)) -> bId == c; _ -> False
    pure (aId, bId)
  withAgent 3 agentCfg {messageRetryInterval = fastMessageRetryInterval} initAgentServers testDB2 $ \b' -> runRight_ $ do
    subscribeConnection b' aId
    get b' =##> \case ("", c, Msg "1") -> c == aId; _ -> False
    3 <- sendMessage b' aId SMP.noMsgFlags "hello"
    get b' ##> ("", aId, SENT 3)
    get a =##> \case ("", c, Msg "hello") -> c == bId; _ -> False
    4 <- sendMessage b' aId SMP.noMsgFlags "hello 2"
    pGet' b' False =##> \case ("", c, AEvt _ (MWARN 4 (SMP _ QUOTA))) -> aId == c; _ -> False
    ackMessage b' aId 2 Nothing
    ackMessage a bId 4 Nothing
    liftIO . getInAnyOrder b' $
      [ \case ("", c, AEvt SAEConn (MSGERR MsgMeta {integrity = MsgError (MsgSkipped 3 3)})) -> c == aId; _ -> False,
        \case ("", c, AEvt SAEConn QCONT) -> c == aId; _ -> False,
        \case ("", c, AEvt SAEConn (SENT 4)) -> c == aId; _ -> False
      ]
    get a =##> \case ("", c, Msg "hello 2") -> c == bId; _ -> False
    ackMessage a bId 6 Nothing
    get a =##> \case ("", c, QCONT) -> c == bId; _ -> False
  disposeAgentClient a
  where
    cfg' = updateCfg (cfgMS msType) $ \cfg_ -> cfg_ {msgQueueQuota = 1}

testJoinFullContactAsync :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testJoinFullContactAsync (t, msType) = withSmpServerConfigOn t cfg' testPort $ \_ -> do
  (contactId, qInfo) <- fillContactAddress
  withAgent 2 agentCfg {commandQuotaRetryInterval = fastRetryInterval} initAgentServers testDB2 $ \bob -> do
    aliceId <- runRight $ do
      (aliceId, _) <- A.prepareConnectionToJoin bob 1 True qInfo PQSupportOn
      A.joinConnectionAsync bob "2" False aliceId True qInfo "bob's connInfo" PQSupportOn SMSubscribe
      pure aliceId
    threadDelay 500000
    noMessages bob "joining should be retried while the address is full"
    withAgent 1 agentCfg initAgentServers testDB $ \alice -> runRight_ $ do
      subscribeConnection alice contactId
      ("", _, A.REQ _ _ _ "carol's connInfo" _ _) <- get alice
      get bob =##> \case ("2", c, JOINED False) -> c == aliceId; _ -> False
      ("", _, A.REQ _ _ _ "bob's connInfo" _ _) <- get alice
      pure ()
  where
    cfg' = updateCfg (cfgMS msType) $ \cfg_ -> cfg_ {msgQueueQuota = 1}

testJoinFullContactAsyncExpire :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testJoinFullContactAsyncExpire (t, msType) = withSmpServerConfigOn t cfg' testPort $ \_ -> do
  (_, qInfo) <- fillContactAddress
  withAgent 2 agentCfg {quotaExceededTimeout = 2, commandQuotaRetryInterval = fastRetryInterval} initAgentServers testDB2 $ \bob -> do
    aliceId <- runRight $ do
      (aliceId, _) <- A.prepareConnectionToJoin bob 1 True qInfo PQSupportOn
      A.joinConnectionAsync bob "2" False aliceId True qInfo "bob's connInfo" PQSupportOn SMSubscribe
      pure aliceId
    threadDelay 500000
    noMessages bob "joining should be retried until quota exceeded timeout"
    get bob =##> \case ("2", c, ERR (SMP _ QUOTA)) -> c == aliceId; _ -> False
  where
    cfg' = updateCfg (cfgMS msType) $ \cfg_ -> cfg_ {msgQueueQuota = 1}

fillContactAddress :: (HasCallStack, HasTestEnv) => IO (ConnId, ConnectionRequestUri 'CMContact)
fillContactAddress = do
  (contactId, qInfo) <- withAgent 1 agentCfg initAgentServers testDB $ \alice -> runRight $ do
    (contactId, CCLink qInfo Nothing) <- A.createConnection alice NRMInteractive 1 True True SCMContact Nothing Nothing IKPQOn False SMSubscribe
    pure (contactId, qInfo)
  withAgent 3 agentCfg initAgentServers testDB3 $ \carol -> runRight_ $ do
    (aliceId, _) <- A.prepareConnectionToJoin carol 1 True qInfo PQSupportOn
    void $ A.joinConnection carol NRMInteractive 1 aliceId True qInfo "carol's connInfo" PQSupportOn SMSubscribe
  pure (contactId, qInfo)

testDropMsgAfterRcvAttempts :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testDropMsgAfterRcvAttempts ps =
  withSmpServerStoreLogOn ps testPort $ \_ -> do
    let rcvCfg = agentCfg {rcvExpireCount = 2, rcvExpireInterval = 1}
    alice <- getSMPAgentClient' 1 agentCfg initAgentServers testDB
    bob <- getSMPAgentClient' 2 rcvCfg initAgentServers testDB2
    (aliceId, bobId) <- runRight $ makeConnection alice bob
    -- alice sends, bob receives but does NOT ack
    runRight_ $ do
      2 <- sendMessage alice bobId SMP.noMsgFlags "hello"
      get alice ##> ("", bobId, SENT 2)
      get bob =##> \case ("", c, Msg "hello") -> c == aliceId; _ -> False
    -- bob disconnects without acking
    disposeAgentClient bob
    threadDelay 500000
    -- bob reconnects, agent sees duplicate, counter=1
    bob2 <- getSMPAgentClient' 3 rcvCfg initAgentServers testDB2
    runRight_ $ do
      subscribeConnection bob2 aliceId
      get bob2 =##> \case ("", c, Msg "hello") -> c == aliceId; _ -> False
    -- bob disconnects again without acking
    disposeAgentClient bob2
    -- wait for rcvExpireInterval (1 second)
    threadDelay 500000
    -- bob reconnects, agent sees duplicate, counter=2, interval exceeded -> drops
    bob3 <- getSMPAgentClient' 4 rcvCfg initAgentServers testDB2
    runRight_ $ do
      subscribeConnection bob3 aliceId
      get bob3 =##> \case ("", c, ERR (AGENT (A_DUPLICATE (Just DroppedMsg {})))) -> c == aliceId; _ -> False
    disposeAgentClient bob3
    disposeAgentClient alice

testRatchetSync :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testRatchetSync ps = withAgentClients2 $ \alice bob ->
  withSmpServerStoreMsgLogOn ps testPort $ \_ -> do
    (aliceId, bobId, bob2) <- setupDesynchronizedRatchet alice bob
    runRight $ do
      ConnectionStats {ratchetSyncState} <- synchronizeRatchet bob2 aliceId PQSupportOn False
      liftIO $ ratchetSyncState `shouldBe` RSStarted
      get alice =##> ratchetSyncP bobId RSAgreed
      get bob2 =##> ratchetSyncP aliceId RSAgreed
      get alice =##> ratchetSyncP bobId RSOk
      get bob2 =##> ratchetSyncP aliceId RSOk
      exchangeGreetingsMsgIds alice bobId 10 bob2 aliceId 7
    disposeAgentClient bob2

setupDesynchronizedRatchet :: (HasCallStack, HasTestEnv) => AgentClient -> AgentClient -> IO (ConnId, ConnId, AgentClient)
setupDesynchronizedRatchet alice bob = do
  (aliceId, bobId) <- runRight $ makeConnection alice bob
  runRight_ $ do
    2 <- sendMessage alice bobId SMP.noMsgFlags "hello"
    get alice ##> ("", bobId, SENT 2)
    get bob =##> \case ("", c, Msg "hello") -> c == aliceId; _ -> False
    ackMessage bob aliceId 2 Nothing

    3 <- sendMessage bob aliceId SMP.noMsgFlags "hello 2"
    get bob ##> ("", aliceId, SENT 3)
    get alice =##> \case ("", c, Msg "hello 2") -> c == bobId; _ -> False
    ackMessage alice bobId 3 Nothing

    liftIO $ copyFile testDB2 (testDB2 <> ".bak")

    4 <- sendMessage alice bobId SMP.noMsgFlags "hello 3"
    get alice ##> ("", bobId, SENT 4)
    get bob =##> \case ("", c, Msg "hello 3") -> c == aliceId; _ -> False
    ackMessage bob aliceId 4 Nothing

    5 <- sendMessage bob aliceId SMP.noMsgFlags "hello 4"
    get bob ##> ("", aliceId, SENT 5)
    get alice =##> \case ("", c, Msg "hello 4") -> c == bobId; _ -> False
    ackMessage alice bobId 5 Nothing

  disposeAgentClient bob
  threadDelay 250000

  -- importing database backup after progressing ratchet de-synchronizes ratchet
  liftIO $ renameFile (testDB2 <> ".bak") testDB2

  bob2 <- getSMPAgentClient' 3 agentCfg initAgentServers testDB2

  runRight_ $ do
    subscribeConnection bob2 aliceId

    Left A.CMD {cmdErr = PROHIBITED} <- liftIO . runExceptT $ synchronizeRatchet bob2 aliceId PQSupportOn False

    6 <- sendMessage alice bobId SMP.noMsgFlags "hello 5"
    get alice ##> ("", bobId, SENT 6)
    get bob2 =##> ratchetSyncP aliceId RSRequired

    Left A.CMD {cmdErr = PROHIBITED} <- liftIO . runExceptT $ sendMessage bob2 aliceId SMP.noMsgFlags "hello 6"
    pure ()

  pure (aliceId, bobId, bob2)

ratchetSyncP :: ConnId -> RatchetSyncState -> AEntityTransmission 'AEConn -> Bool
ratchetSyncP cId rss = \case
  (_, cId', RSYNC rss' _ ConnectionStats {ratchetSyncState}) ->
    cId' == cId && rss' == rss && ratchetSyncState == rss
  _ -> False

ratchetSyncP' :: ConnId -> RatchetSyncState -> ATransmission -> Bool
ratchetSyncP' cId rss = \case
  (_, cId', AEvt SAEConn (RSYNC rss' _ ConnectionStats {ratchetSyncState})) ->
    cId' == cId && rss' == rss && ratchetSyncState == rss
  _ -> False

testRatchetSyncServerOffline :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testRatchetSyncServerOffline ps = withAgentClients2 $ \alice bob -> do
  (aliceId, bobId, bob2) <- withSmpServerStoreMsgLogOn ps testPort $ \_ ->
    setupDesynchronizedRatchet alice bob

  ("", "", DOWN _ _) <- nGet alice
  ("", "", DOWN _ _) <- nGet bob2

  ConnectionStats {ratchetSyncState} <- runRight $ synchronizeRatchet bob2 aliceId PQSupportOn False
  liftIO $ ratchetSyncState `shouldBe` RSStarted

  withSmpServerStoreMsgLogOn ps testPort $ \_ -> do
    concurrently_
      (getInAnyOrder alice [ratchetSyncP' bobId RSAgreed, serverUpP])
      (getInAnyOrder bob2 [ratchetSyncP' aliceId RSAgreed, serverUpP])
    runRight_ $ do
      get alice =##> ratchetSyncP bobId RSOk
      get bob2 =##> ratchetSyncP aliceId RSOk
      exchangeGreetingsMsgIds alice bobId 10 bob2 aliceId 7
  disposeAgentClient bob2

serverUpP :: ATransmission -> Bool
serverUpP = \case
  ("", "", AEvt SAENone (UP _ _)) -> True
  _ -> False

testRatchetSyncClientRestart :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testRatchetSyncClientRestart ps = do
  alice <- getSMPAgentClient' 1 agentCfg initAgentServers testDB
  bob <- getSMPAgentClient' 2 agentCfg initAgentServers testDB2
  (aliceId, bobId, bob2) <- withSmpServerStoreMsgLogOn ps testPort $ \_ ->
    setupDesynchronizedRatchet alice bob
  ("", "", DOWN _ _) <- nGet alice
  ("", "", DOWN _ _) <- nGet bob2
  ConnectionStats {ratchetSyncState} <- runRight $ synchronizeRatchet bob2 aliceId PQSupportOn False
  ratchetSyncState `shouldBe` RSStarted
  disposeAgentClient bob2
  bob3 <- getSMPAgentClient' 3 agentCfg initAgentServers testDB2
  withSmpServerStoreMsgLogOn ps testPort $ \_ -> do
    runRight_ $ do
      ("", "", UP _ _) <- nGet alice
      subscribeConnection bob3 aliceId
      get alice =##> ratchetSyncP bobId RSAgreed
      get bob3 =##> ratchetSyncP aliceId RSAgreed
      get alice =##> ratchetSyncP bobId RSOk
      get bob3 =##> ratchetSyncP aliceId RSOk
      exchangeGreetingsMsgIds alice bobId 10 bob3 aliceId 7
  disposeAgentClient alice
  disposeAgentClient bob
  disposeAgentClient bob3

testRatchetSyncSuspendForeground :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testRatchetSyncSuspendForeground ps = do
  alice <- getSMPAgentClient' 1 agentCfg initAgentServers testDB
  bob <- getSMPAgentClient' 2 agentCfg initAgentServers testDB2
  (aliceId, bobId, bob2) <- withSmpServerStoreMsgLogOn ps testPort $ \_ ->
    setupDesynchronizedRatchet alice bob

  ("", "", DOWN _ _) <- nGet alice
  ("", "", DOWN _ _) <- nGet bob2

  ConnectionStats {ratchetSyncState} <- runRight $ synchronizeRatchet bob2 aliceId PQSupportOn False
  liftIO $ ratchetSyncState `shouldBe` RSStarted

  suspendAgent bob2 0
  threadDelay 100000
  foregroundAgent bob2

  withSmpServerStoreMsgLogOn ps testPort $ \_ -> do
    concurrently_
      (getInAnyOrder alice [ratchetSyncP' bobId RSAgreed, serverUpP])
      (getInAnyOrder bob2 [ratchetSyncP' aliceId RSAgreed, serverUpP])
    runRight_ $ do
      get alice =##> ratchetSyncP bobId RSOk
      get bob2 =##> ratchetSyncP aliceId RSOk
      exchangeGreetingsMsgIds alice bobId 10 bob2 aliceId 7
  disposeAgentClient alice
  disposeAgentClient bob
  disposeAgentClient bob2

testRatchetSyncSimultaneous :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testRatchetSyncSimultaneous ps = do
  alice <- getSMPAgentClient' 1 agentCfg initAgentServers testDB
  bob <- getSMPAgentClient' 2 agentCfg initAgentServers testDB2
  (aliceId, bobId, bob2) <- withSmpServerStoreMsgLogOn ps testPort $ \_ ->
    setupDesynchronizedRatchet alice bob

  ("", "", DOWN _ _) <- nGet alice
  ("", "", DOWN _ _) <- nGet bob2

  ConnectionStats {ratchetSyncState = bRSS} <- runRight $ synchronizeRatchet bob2 aliceId PQSupportOn False
  liftIO $ bRSS `shouldBe` RSStarted

  ConnectionStats {ratchetSyncState = aRSS} <- runRight $ synchronizeRatchet alice bobId PQSupportOn True
  liftIO $ aRSS `shouldBe` RSStarted

  withSmpServerStoreMsgLogOn ps testPort $ \_ -> do
    concurrently_
      (getInAnyOrder alice [ratchetSyncP' bobId RSAgreed, serverUpP])
      (getInAnyOrder bob2 [ratchetSyncP' aliceId RSAgreed, serverUpP])
    runRight_ $ do
      get alice =##> ratchetSyncP bobId RSOk
      get bob2 =##> ratchetSyncP aliceId RSOk
      exchangeGreetingsMsgIds alice bobId 10 bob2 aliceId 7
  disposeAgentClient alice
  disposeAgentClient bob
  disposeAgentClient bob2

testRatchetSyncReplayedKey :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testRatchetSyncReplayedKey ps = withAgentClients2 $ \alice bob -> do
  (aliceId, bobId, bob2) <- withSmpServerStoreMsgLogOn ps testPort $ \_ ->
    setupDesynchronizedRatchet alice bob
  ("", "", DOWN _ _) <- nGet alice
  ("", "", DOWN _ _) <- nGet bob2
  _ <- runRight $ synchronizeRatchet bob2 aliceId PQSupportOn False
  Right pks <- withTransaction (store $ agentEnv bob2) (`getRatchetX3dhKeys` aliceId)
  Right (SomeConn _ (DuplexConnection _ _ (sq :| _))) <- withTransaction (store $ agentEnv bob2) (`getConn` aliceId)
  withSmpServerStoreMsgLogOn ps testPort $ \_ -> do
    concurrently_
      (getInAnyOrder alice [ratchetSyncP' bobId RSAgreed, serverUpP])
      (getInAnyOrder bob2 [ratchetSyncP' aliceId RSAgreed, serverUpP])
    get alice =##> ratchetSyncP bobId RSOk
    get bob2 =##> ratchetSyncP aliceId RSOk
    withTransaction (store $ agentEnv alice) $ \db -> deleteRatchetKeyHashesExpired db 0 100
    let keyMsg = AgentRatchetKey {agentVersion = currentSMPAgentVersion, e2eEncryption = CR.mkRcvE2ERatchetParams CR.currentE2EEncryptVersion pks, info = ""}
    Right _ <- runReaderT (runExceptT $ sendAgentMessage bob2 sq SMP.noMsgFlags $ smpEncode keyMsg) (agentEnv bob2)
    runRight_ $ exchangeGreetingsMsgIds alice bobId 10 bob2 aliceId 7
  disposeAgentClient bob2

testRatchetSyncRepeated :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testRatchetSyncRepeated ps = withAgentClients2 $ \alice bob -> do
  (aliceId, bobId, bob2) <- startRatchetSyncOffline ps alice bob
  ConnectionStats {ratchetSyncState = rss2} <- runRight $ synchronizeRatchet bob2 aliceId PQSupportOn True
  rss2 `shouldBe` RSStarted

  withSmpServerStoreMsgLogOn ps testPort $ \_ -> do
    concurrently_
      (getInAnyOrder alice [ratchetSyncP' bobId RSAgreed, serverUpP])
      (getInAnyOrder bob2 [ratchetSyncP' aliceId RSAgreed, serverUpP])
    runRight_ $ do
      get alice =##> ratchetSyncP bobId RSAgreed
      get alice =##> ratchetSyncP bobId RSOk
      get bob2 =##> ratchetSyncP aliceId RSOk
      msgId <- sendMessage alice bobId SMP.noMsgFlags "hello"
      get alice ##> ("", bobId, SENT msgId)
      get bob2 =##> \case ("", c, Msg "hello") -> c == aliceId; _ -> False
      ackMessage bob2 aliceId 8 Nothing
  map fst <$> processedRatchetKeyHashes bob2 `shouldReturn` [aliceId, aliceId]
  disposeAgentClient bob2

testRatchetSyncFailedKeyNotProcessed :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testRatchetSyncFailedKeyNotProcessed ps = withAgentClients2 $ \alice bob -> do
  (aliceId, bobId, bob2) <- startRatchetSyncOffline ps alice bob
  withTransaction (store $ agentEnv bob2) $ \db ->
    DB.execute_ db "UPDATE ratchets SET x3dh_priv_key_1 = NULL"

  withSmpServerStoreMsgLogOn ps testPort $ \_ ->
    concurrently_
      (getInAnyOrder alice [ratchetSyncP' bobId RSAgreed, serverUpP])
      (getInAnyOrder bob2 [x3dhKeysNotFoundP aliceId, serverUpP])
  map fst <$> processedRatchetKeyHashes alice `shouldReturn` [bobId]
  processedRatchetKeyHashes bob2 `shouldReturn` []
  disposeAgentClient bob2
  where
    x3dhKeysNotFoundP :: ConnId -> ATransmission -> Bool
    x3dhKeysNotFoundP cId = \case
      (_, cId', AEvt SAEConn (ERR (A.INTERNAL e))) -> cId' == cId && "SEX3dhKeysNotFound" `isPrefixOf` e
      _ -> False

testRatchetSyncFailedRecreationNoReply :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testRatchetSyncFailedRecreationNoReply ps = withAgentClients2 $ \alice bob -> do
  (_, bobId, bob2) <- startRatchetSyncOffline ps alice bob
  aliceSndMsgs <- sndMessages alice
  withTransaction (store $ agentEnv alice) $ \db ->
    DB.execute_ db "CREATE TRIGGER fail_ratchet_insert BEFORE INSERT ON ratchets BEGIN SELECT RAISE(ABORT, 'ratchet insert failed'); END"
  withSmpServerStoreMsgLogOn ps testPort $ \_ ->
    concurrently_
      (getInAnyOrder alice [ratchetInsertFailedP bobId, serverUpP])
      (getInAnyOrder bob2 [serverUpP])
  processedRatchetKeyHashes alice `shouldReturn` []
  sndMessages alice `shouldReturn` aliceSndMsgs
  disposeAgentClient bob2
  where
    ratchetInsertFailedP :: ConnId -> ATransmission -> Bool
    ratchetInsertFailedP cId = \case
      (_, cId', AEvt SAEConn (ERR (A.INTERNAL e))) -> cId' == cId && "ratchet insert failed" `isInfixOf` e
      _ -> False

testRatchetSyncStartFailedNoKey :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testRatchetSyncStartFailedNoKey ps = withAgentClients2 $ \alice bob -> do
  (aliceId, _, bob2) <- withSmpServerStoreMsgLogOn ps testPort $ \_ ->
    setupDesynchronizedRatchet alice bob
  bobSndMsgs <- sndMessages bob2
  withTransaction (store $ agentEnv bob2) $ \db ->
    DB.execute_ db "CREATE TRIGGER fail_ratchet_update BEFORE UPDATE ON ratchets BEGIN SELECT RAISE(ABORT, 'ratchet update failed'); END"
  Left (A.INTERNAL e) <- runExceptT $ synchronizeRatchet bob2 aliceId PQSupportOff False
  e `shouldContain` "ratchet update failed"
  ConnectionStats {ratchetSyncState} <- runRight $ getConnectionServers bob2 aliceId
  ratchetSyncState `shouldBe` RSRequired
  withTransaction (store $ agentEnv bob2) (`DB.query_` "SELECT conn_id, pq_support FROM connections") `shouldReturn` [(aliceId, PQSupportOn)]
  sndMessages bob2 `shouldReturn` bobSndMsgs
  disposeAgentClient bob2

startRatchetSyncOffline :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> AgentClient -> AgentClient -> IO (ConnId, ConnId, AgentClient)
startRatchetSyncOffline ps alice bob = do
  (aliceId, bobId, bob2) <- withSmpServerStoreMsgLogOn ps testPort $ \_ ->
    setupDesynchronizedRatchet alice bob
  ("", "", DOWN _ _) <- nGet alice
  ("", "", DOWN _ _) <- nGet bob2
  ConnectionStats {ratchetSyncState} <- runRight $ synchronizeRatchet bob2 aliceId PQSupportOn False
  ratchetSyncState `shouldBe` RSStarted
  pure (aliceId, bobId, bob2)

processedRatchetKeyHashes :: AgentClient -> IO [(ConnId, ByteString)]
processedRatchetKeyHashes c = withTransaction (store $ agentEnv c) (`DB.query_` "SELECT conn_id, hash FROM processed_ratchet_key_hashes")

sndMessages :: AgentClient -> IO [(ConnId, Int64)]
sndMessages c = withTransaction (store $ agentEnv c) (`DB.query_` "SELECT conn_id, internal_id FROM snd_messages ORDER BY conn_id, internal_id")

rcvMessages :: AgentClient -> IO [(ConnId, Int64)]
rcvMessages c = withTransaction (store $ agentEnv c) (`DB.query_` "SELECT conn_id, internal_id FROM rcv_messages ORDER BY conn_id, internal_id")

sndDeliveries :: AgentClient -> IO [(ConnId, Int64)]
sndDeliveries c = withTransaction (store $ agentEnv c) (`DB.query_` "SELECT conn_id, internal_id FROM snd_message_deliveries ORDER BY conn_id, internal_id")

waitDeleted :: HasCallStack => IO [(ConnId, Int64)] -> (ConnId, Int64) -> IO ()
waitDeleted getMsgs msg = go (100 :: Int)
  where
    go n = do
      msgs <- getMsgs
      when (msg `elem` msgs) $
        if n > 0
          then threadDelay 100000 >> go (n - 1)
          else expectationFailure $ "message was not deleted: " <> show msg

connInvitations :: AgentClient -> IO [(InvitationId, Maybe ConnId)]
connInvitations c = withTransaction (store $ agentEnv c) (`DB.query_` "SELECT invitation_id, contact_conn_id FROM conn_invitations")

getMsg :: AgentClient -> ConnId -> ExceptT AgentErrorType IO a -> ExceptT AgentErrorType IO a
getMsg c cId action = do
  liftIO $ noMessages c "nothing should be delivered before GET"
  [Right (Just _)] <- lift $ getConnectionMessages c [ConnMsgReq cId 1 Nothing]
  action

getMSGNTF :: AgentClient -> ConnId -> ExceptT AgentErrorType IO ()
getMSGNTF c cId =
  get c =##> \case ("", c', MSGNTF {}) -> c' == cId; _ -> False

testOnlyCreatePull :: HasTestEnv => IO ()
testOnlyCreatePull = withAgentClients2 $ \alice bob -> runRight_ $ do
  (bobId, qInfo) <- createConnection alice 1 True SCMInvitation Nothing SMOnlyCreate
  (aliceId, sqSecured) <- joinConnection bob 1 True qInfo "bob's connInfo" SMOnlyCreate
  liftIO $ sqSecured `shouldBe` True
  Just ("", _, CONF confId _ "bob's connInfo") <- getMsg alice bobId $ timeout 5_000000 $ get alice
  getMSGNTF alice bobId
  allowConnection alice bobId confId "alice's connInfo"
  liftIO $ threadDelay 1_000000
  getMsg bob aliceId $ do
    get bob ##> ("", aliceId, INFO "alice's connInfo")
    get bob ##> ("", aliceId, CON)
  getMSGNTF bob aliceId
  liftIO $ threadDelay 1_000000
  get alice ##> ("", bobId, CON) -- sent to initiating party after sending confirmation
  -- exchange messages
  2 <- sendMessage alice bobId SMP.noMsgFlags "hello"
  get alice ##> ("", bobId, SENT 2)
  getMsg bob aliceId $
    get bob =##> \case ("", c, Msg "hello") -> c == aliceId; _ -> False
  ackMessage bob aliceId 2 Nothing
  getMSGNTF bob aliceId
  3 <- sendMessage bob aliceId SMP.noMsgFlags "hello too"
  get bob ##> ("", aliceId, SENT 3)
  getMsg alice bobId $
    get alice =##> \case ("", c, Msg "hello too") -> c == bobId; _ -> False
  ackMessage alice bobId 3 Nothing
  getMSGNTF alice bobId

makeConnection :: AgentClient -> AgentClient -> ExceptT AgentErrorType IO (ConnId, ConnId)
makeConnection = makeConnection_ PQSupportOn

makeConnection_ :: PQSupport -> AgentClient -> AgentClient -> ExceptT AgentErrorType IO (ConnId, ConnId)
makeConnection_ pqEnc alice bob = makeConnectionForUsers_ pqEnc alice 1 bob 1

makeConnectionForUsers :: HasCallStack => AgentClient -> UserId -> AgentClient -> UserId -> ExceptT AgentErrorType IO (ConnId, ConnId)
makeConnectionForUsers = makeConnectionForUsers_ PQSupportOn

makeConnectionForUsers_ :: HasCallStack => PQSupport -> AgentClient -> UserId -> AgentClient -> UserId -> ExceptT AgentErrorType IO (ConnId, ConnId)
makeConnectionForUsers_ pqSupport alice aliceUserId bob bobUserId = do
  (bobId, CCLink qInfo Nothing) <- A.createConnection alice NRMInteractive aliceUserId True True SCMInvitation Nothing Nothing (IKLinkPQ pqSupport) False SMSubscribe
  (aliceId, _) <- A.prepareConnectionToJoin bob bobUserId True qInfo pqSupport
  sqSecured' <- A.joinConnection bob NRMInteractive bobUserId aliceId True qInfo "bob's connInfo" pqSupport SMSubscribe
  liftIO $ sqSecured' `shouldBe` True
  ("", _, A.CONF confId pqSup' _ "bob's connInfo") <- get alice
  liftIO $ pqSup' `shouldBe` pqSupport
  allowConnection alice bobId confId "alice's connInfo"
  let pqEnc = CR.pqSupportToEnc pqSupport
  get alice ##> ("", bobId, A.CON pqEnc)
  get bob ##> ("", aliceId, A.INFO pqSupport "alice's connInfo")
  get bob ##> ("", aliceId, A.CON pqEnc)
  pure (aliceId, bobId)

testInactiveNoSubs :: HasTestEnv => (ASrvTransport, AStoreType) -> IO ()
testInactiveNoSubs (t, msType) = do
  let cfg' = updateCfg (cfgMS msType) $ \cfg_ -> cfg_ {inactiveClientExpiration = Just ExpirationConfig {ttl = 1, checkInterval = 1}}
  withSmpServerConfigOn t cfg' testPort $ \_ ->
    withAgent 1 agentCfg initAgentServers testDB $ \alice -> do
      runRight_ . void $ createConnection alice 1 True SCMInvitation Nothing SMOnlyCreate -- do not subscribe to pass noSubscriptions check
      Just (_, _, AEvt SAENone (CONNECT _ _)) <- timeout 2000000 $ atomically (readTBQueue $ subQ alice)
      Just (_, _, AEvt SAENone (DISCONNECT _ _)) <- timeout 5000000 $ atomically (readTBQueue $ subQ alice)
      pure ()

testInactiveWithSubs :: HasTestEnv => (ASrvTransport, AStoreType) -> IO ()
testInactiveWithSubs (t, msType) = do
  let cfg' = updateCfg (cfgMS msType) $ \cfg_ -> cfg_ {inactiveClientExpiration = Just ExpirationConfig {ttl = 1, checkInterval = 1}}
  withSmpServerConfigOn t cfg' testPort $ \_ ->
    withAgent 1 agentCfg initAgentServers testDB $ \alice -> do
      runRight_ . void $ createConnection alice 1 True SCMInvitation Nothing SMSubscribe
      Nothing <- 800000 `timeout` get alice
      liftIO $ threadDelay 1200000
      -- and after 2 sec of inactivity no DOWN is sent as we have a live subscription
      liftIO $ timeout 1200000 (get alice) `shouldReturn` Nothing

testActiveClientNotDisconnected :: HasTestEnv => (ASrvTransport, AStoreType) -> IO ()
testActiveClientNotDisconnected (t, msType) = do
  let cfg' = updateCfg (cfgMS msType) $ \cfg_ -> cfg_ {inactiveClientExpiration = Just ExpirationConfig {ttl = 1, checkInterval = 1}}
  withSmpServerConfigOn t cfg' testPort $ \_ ->
    withAgent 1 agentCfg initAgentServers testDB $ \alice -> do
      ts <- getSystemTime
      runRight_ $ do
        (connId, _cReq) <- createConnection alice 1 True SCMInvitation Nothing SMSubscribe
        keepSubscribing alice connId ts
  where
    keepSubscribing :: AgentClient -> ConnId -> SystemTime -> ExceptT AgentErrorType IO ()
    keepSubscribing alice connId ts = do
      ts' <- liftIO getSystemTime
      if milliseconds ts' - milliseconds ts < 2200
        then do
          -- keep sending SUB for 2.2 seconds
          liftIO $ threadDelay 200000
          subscribeConnection alice connId
          keepSubscribing alice connId ts
        else do
          -- check that nothing is sent from agent
          Nothing <- 800000 `timeout` get alice
          liftIO $ threadDelay 1200000
          -- and after 2 sec of inactivity no DOWN is sent as we have a live subscription
          liftIO $ timeout 1200000 (get alice) `shouldReturn` Nothing
    milliseconds ts = systemSeconds ts * 1000 + fromIntegral (systemNanoseconds ts `div` 1000000)

testAgentStartTimeout :: HasTestEnv => IO ()
testAgentStartTimeout = do
  Right st <- createStore testDB
  locked <- newEmptyTMVarIO
  unlock <- newEmptyTMVarIO
  locker <- async $ withTransaction st $ \db -> do
    lockClientNotices db
    atomically $ putTMVar locked ()
    atomically $ readTMVar unlock
  atomically $ readTMVar locked
  r <- timeout 100000 $ runExceptT $ getSMPAgentClient_ 1 agentCfg initAgentServers st False
  atomically $ putTMVar unlock ()
  wait locker
  case r of
    Nothing -> closeDBStore st
    Just c -> mapM_ disposeAgentClient c >> expectationFailure "agent started after timeout"

testSuspendingAgent :: HasTestEnv => IO ()
testSuspendingAgent =
  withAgentClients2 $ \a b -> runRight_ $ do
    (aId, bId) <- makeConnection a b
    2 <- sendMessage a bId SMP.noMsgFlags "hello"
    get a ##> ("", bId, SENT 2)
    get b =##> \case ("", c, Msg "hello") -> c == aId; _ -> False
    ackMessage b aId 2 Nothing
    liftIO $ suspendAgent b 1000000
    get' b ##> ("", "", SUSPENDED)
    3 <- sendMessage a bId SMP.noMsgFlags "hello 2"
    get a ##> ("", bId, SENT 3)
    Nothing <- 100000 `timeout` get b
    liftIO $ foregroundAgent b
    get b =##> \case ("", c, Msg "hello 2") -> c == aId; _ -> False

testSuspendingAgentCompleteSending :: HasTestEnv => (ASrvTransport, AStoreType) -> IO ()
testSuspendingAgentCompleteSending ps = withAgentClients2 $ \a b -> do
  (aId, bId) <- withSmpServerStoreLogOn ps testPort $ \_ -> runRight $ do
    (aId, bId) <- makeConnection a b
    2 <- sendMessage a bId SMP.noMsgFlags "hello"
    get a ##> ("", bId, SENT 2)
    get b =##> \case ("", c, Msg "hello") -> c == aId; _ -> False
    ackMessage b aId 2 Nothing
    pure (aId, bId)
  runRight_ $ do
    ("", "", DOWN {}) <- nGet a
    ("", "", DOWN {}) <- nGet b
    3 <- sendMessage b aId SMP.noMsgFlags "hello too"
    4 <- sendMessage b aId SMP.noMsgFlags "how are you?"
    liftIO $ threadDelay 100000
    liftIO $ suspendAgent b 5000000
  withSmpServerStoreLogOn ps testPort $ \_ -> runRight_ @AgentErrorType $ do
    -- there will be no UP event for b, because re-subscriptions are suspended until the agent is in foreground
    get b =##> \case ("", c, SENT 3) -> c == aId; _ -> False
    get b =##> \case ("", c, SENT 4) -> c == aId; _ -> False
    nGet b ##> ("", "", SUSPENDED)
    liftIO $
      getInAnyOrder
        a
        [ \case ("", c, AEvt _ (Msg "hello too")) -> c == bId; _ -> False,
          \case ("", "", AEvt _ UP {}) -> True; _ -> False
        ]
    ackMessage a bId 3 Nothing
    get a =##> \case ("", c, Msg "how are you?") -> c == bId; _ -> False
    ackMessage a bId 4 Nothing

testSuspendingAgentTimeout :: HasTestEnv => (ASrvTransport, AStoreType) -> IO ()
testSuspendingAgentTimeout ps = withAgentClients2 $ \a b -> do
  (aId, _) <- withSmpServer ps . runRight $ do
    (aId, bId) <- makeConnection a b
    2 <- sendMessage a bId SMP.noMsgFlags "hello"
    get a ##> ("", bId, SENT 2)
    get b =##> \case ("", c, Msg "hello") -> c == aId; _ -> False
    ackMessage b aId 2 Nothing
    pure (aId, bId)

  runRight_ $ do
    ("", "", DOWN {}) <- nGet a
    ("", "", DOWN {}) <- nGet b
    3 <- sendMessage b aId SMP.noMsgFlags "hello too"
    4 <- sendMessage b aId SMP.noMsgFlags "how are you?"
    liftIO $ suspendAgent b 100000
    ("", "", SUSPENDED) <- nGet b
    pure ()

testSuspendingAgentCompleteSendingFile :: HasTestEnv => (ASrvTransport, AStoreType) -> IO ()
testSuspendingAgentCompleteSendingFile ps =
  withSmpServer ps $ withXFTPServerThreadOn $ \_ -> withAgentClients2 $ \a b -> runRight_ $ do
    (aId, bId) <- makeConnection a b
    let filePath = senderFiles </> "testfile"
    liftIO $ B.writeFile filePath "file content"
    xftpStartWorkers b (Just senderFiles)
    sfId <- xftpSendFile b 1 (CryptoFile filePath Nothing) 1 Nothing
    liftIO $ do
      suspendAgent b 60000000
      timeout 5000000 (waitSuspendedOp b sndFilesOp) `shouldReturn` Just ()
      suspendedOps b `shouldReturn` [True, True, False]
    ("", _, SFPROG _ _) <- sfGet b
    ("", sfId', SFDONE {}) <- sfGet b
    liftIO $ sfId' `shouldBe` sfId
    msgId <- sendMessage b aId SMP.noMsgFlags "file description"
    liftIO $ do
      xftpDeleteSndFileInternal b sfId
      suspendedOps b `shouldReturn` [True, True, True]
    get b ##> ("", aId, SENT msgId)
    liftIO $ timeout 5000000 (nGet b) `shouldReturn` Just ("", "", SUSPENDED)
    get a =##> \case ("", c, Msg "file description") -> c == bId; _ -> False
  where
    waitSuspendedOp :: AgentClient -> (AgentClient -> TVar AgentOpState) -> IO ()
    waitSuspendedOp c op = atomically $ readTVar (op c) >>= checkSTM . opSuspended
    suspendedOps :: AgentClient -> IO [Bool]
    suspendedOps c = mapM (\op -> opSuspended <$> readTVarIO (op c)) [rcvNetworkOp, sndFilesOp, msgDeliveryOp]

testBatchedSubscriptions :: HasTestEnv => Int -> Int -> (ASrvTransport, AStoreType) -> IO ()
testBatchedSubscriptions nCreate nDel ps@(t, ASType qsType _) = do
  (conns, conns') <- withAgentClientsCfgServers2 agentCfg agentCfg initAgentServers2 $ \a b -> do
    conns <- runServers $ do
      conns <- replicateM nCreate $ makeConnection_ PQSupportOff a b
      forM_ conns $ \(aId, bId) -> exchangeGreetings_ PQEncOff a bId b aId
      let (aIds', bIds') = unzip $ take nDel conns
      delete a bIds'
      delete b aIds'
      liftIO $ threadDelay 1000000
      pure conns
    let conns' = drop nDel conns
        (aIds', bIds') = unzip conns'
    down a bIds'
    down b aIds'
    runServers $ do
      up a bIds'
      up b aIds'
    down a bIds'
    down b aIds'
    pure (conns, conns')
  withAgentClientsCfgServers2 agentCfg agentCfg initAgentServers2 $ \a b -> do
    runServers $ do
      liftIO $ threadDelay 1000000
      let (aIds, bIds) = unzip conns
          (aIds', bIds') = unzip conns'
      subscribe a bIds'
      subscribe b aIds'
      forM_ conns' $ \(aId, bId) -> exchangeGreetingsMsgId_ PQEncOff 4 a bId b aId
      void $ resubscribeConnections a bIds
      void $ resubscribeConnections b aIds
      forM_ conns' $ \(aId, bId) -> exchangeGreetingsMsgId_ PQEncOff 6 a bId b aId
      delete a bIds'
      delete b aIds'
      deleteFail a bIds'
      deleteFail b aIds'
  where
    down c = receivedFor $ do
      ("", "", DOWN _ cs') <- nGet c
      pure cs'
    up c = receivedFor $ do
      ("", "", UP _ cs') <- nGet c
      pure cs'
    receivedFor getConns cs = go S.empty
      where
        go received
          | received == S.fromList cs = pure ()
          | otherwise = do
              cs' <- getConns
              liftIO $ S.fromList cs' `S.isSubsetOf` S.fromList cs `shouldBe` True
              go $ received <> S.fromList cs'
    subscribe :: AgentClient -> [ConnId] -> ExceptT AgentErrorType IO ()
    subscribe c cs = do
      subscribeAllConnections c False Nothing
      liftIO $ up c cs
    delete :: AgentClient -> [ConnId] -> ExceptT AgentErrorType IO ()
    delete c cs = do
      r <- deleteConnections c cs
      liftIO $ do
        all isRight r `shouldBe` True
        M.keys r `shouldMatchList` cs
    deleteFail :: AgentClient -> [ConnId] -> ExceptT AgentErrorType IO ()
    deleteFail c cs = do
      r <- deleteConnections c cs
      liftIO $ do
        all (== Left (CONN NOT_FOUND "")) r `shouldBe` True
        M.keys r `shouldMatchList` cs
    runServers :: ExceptT AgentErrorType IO a -> IO a
    runServers a = do
      withSmpServerStoreLogOn ps testPort $ \t1 -> do
        res <- withSmpServerConfigOn t (cfgS2QS qsType) testPort2 $ \t2 ->
          runRight a `finally` killThread t2
        killThread t1
        pure res

testBatchedPendingMessages :: HasTestEnv => Int -> Int -> IO ()
testBatchedPendingMessages nCreate nMsgs =
  withA $ \a -> do
    conns <- withB $ \b -> runRight $ do
      replicateM nCreate $ makeConnection a b
    let msgConns = take nMsgs conns
    runRight_ $ forM_ msgConns $ \(_, bId) -> sendMessage a bId SMP.noMsgFlags "hello"
    replicateM_ nMsgs $ get a =##> \case ("", cId, SENT _) -> isJust $ find ((cId ==) . snd) msgConns; _ -> False
    withB $ \b -> runRight_ $ do
      let aIds = map fst conns
      subscribeAllConnections b False Nothing
      (ups, msgs) <- partitionEithers <$> replicateM (nMsgs + 1) (upOrMsg b)
      liftIO $ map S.fromList ups `shouldBe` [S.fromList aIds]
      forM_ msgs $ \(cId, msgId) -> do
        liftIO $ isJust (find ((cId ==) . fst) msgConns) `shouldBe` True
        ackMessage b cId msgId Nothing
  where
    withA = withAgent 1 agentCfg initAgentServers testDB
    withB = withAgent 2 agentCfg initAgentServers testDB2
    upOrMsg :: AgentClient -> ExceptT AgentErrorType IO (Either [ConnId] (ConnId, AgentMsgId))
    upOrMsg b =
      pGet b >>= \case
        ("", "", AEvt SAENone (UP _ aIds')) -> pure $ Left aIds'
        ("", cId, AEvt SAEConn (Msg' msgId _ "hello")) -> pure $ Right (cId, msgId)
        r -> error $ "unexpected event: " <> show r

testSendMessagesB :: HasTestEnv => IO ()
testSendMessagesB = withAgentClients2 $ \a b -> runRight_ $ do
  (aId, bId) <- makeConnection a b
  let msg cId body = Right (cId, PQEncOn, SMP.noMsgFlags, vrValue body)
  [SentB 2, SentB 3, SentB 4] <- sendMessagesB a ([msg bId "msg 1", msg "" "msg 2", msg "" "msg 3"] :: [Either AgentErrorType MsgReq])
  get a ##> ("", bId, SENT 2)
  get a ##> ("", bId, SENT 3)
  get a ##> ("", bId, SENT 4)
  receiveMsg b aId 2 "msg 1"
  receiveMsg b aId 3 "msg 2"
  receiveMsg b aId 4 "msg 3"

#if !defined(dbPostgres)
testSendNotHeld :: HasTestEnv => IO ()
testSendNotHeld = withAgentClients2 $ \a b -> runRight_ $ do
  (aId, bId) <- makeConnection a b
  let msg cId body = Right (cId, PQEncOn, SMP.noMsgFlags, vrValue body)
      setHolds h = liftIO $ withTransaction (store $ agentEnv a) $ \db -> setConnHolds db bId h
  setHolds False
  [Left (CONN NOT_HELD _), Left (CONN NOT_HELD _)] <- sendMessagesB a ([msg bId "msg 1", msg "" "msg 2"] :: [Either AgentErrorType MsgReq])
  -- the refused messages took no message IDs
  setHolds True
  [SentB 2] <- sendMessagesB a ([msg bId "msg 3"] :: [Either AgentErrorType MsgReq])
  get a ##> ("", bId, SENT 2)
  receiveMsg b aId 2 "msg 3"

#endif
#if !defined(dbPostgres)
testMoveConnection :: HasTestEnv => IO ()
testMoveConnection = withAgentClients3 $ \a1 b a2 -> runRight_ $ do
  (aId, bId) <- makeConnection a1 b
  exchangeGreetings a1 bId b aId
  snapshot <- exportConnection a1 bId
  -- the device that gave the connection away cannot use it or give it again
  Left (CONN NOT_HELD _) <- tryError $ A.sendMessage a1 bId PQEncOn SMP.noMsgFlags "not sent"
  Left (CONN NOT_HELD _) <- tryError $ subscribeConnection a1 bId
  Left (CONN NOT_HELD _) <- tryError $ exportConnection a1 bId
  Left (CONN NOT_HELD _) <- tryError $ synchronizeRatchet a1 bId PQSupportOn True
  Left (CONN NOT_HELD _) <- tryError $ switchConnection a1 NRMInteractive bId
  Left (CONN NOT_HELD _) <- tryError $ ackMessage a1 bId 3 Nothing
  -- a message sent before the new holder subscribes is delivered to the old device, which leaves it at the router
  (4, PQEncOn) <- A.sendMessage b aId PQEncOn SMP.noMsgFlags "during the move"
  get b ##> ("", aId, SENT 4)
  importConnection a2 1 snapshot
  get a1 ##> ("", bId, END)
  receiveMsg a2 bId 4 "during the move"
  exchangeGreetingsMsgId 5 a2 bId b aId
  -- the new holder cannot be overwritten by an old snapshot
  Left (CONN DUPLICATE _) <- tryError $ importConnection a2 1 snapshot
  -- the device that gave the connection away deletes it: the queues stay at the routers for the new holder
  deleteConnection a1 bId
  exchangeGreetingsMsgId 7 a2 bId b aId
  -- the connection goes back to the first device
  snapshot' <- exportConnection a2 bId
  importConnection a1 1 snapshot'
  get a2 ##> ("", bId, END)
  exchangeGreetingsMsgId 9 a1 bId b aId

#endif
#if !defined(dbPostgres)
-- The holder is lost with the ratchet. A device that has the queues, but no ratchet, takes the connection
-- and agrees a new ratchet with the peer, that only sees a ratchet re-synchronization.
testTakeConnectionNoRatchet :: HasTestEnv => IO ()
testTakeConnectionNoRatchet = withAgentClients2 $ \a b -> runRight_ $ do
  (aId, bId) <- makeConnection a b
  exchangeGreetings a bId b aId
  -- the snapshot is the lost holder
  _ <- exportConnection a bId
  liftIO $ withTransaction (store $ agentEnv a) $ \db -> setConnHolds db bId True
  subscribeConnection a bId
  ConnectionStats {ratchetSyncState} <- synchronizeRatchet a bId PQSupportOn True
  liftIO $ ratchetSyncState `shouldBe` RSStarted
  get b =##> ratchetSyncP aId RSAgreed
  get a =##> ratchetSyncP bId RSAgreed
  get b =##> ratchetSyncP aId RSOk
  get a =##> ratchetSyncP bId RSOk
  sendRecv a bId b aId "after the takeover"
  sendRecv b aId a bId "reply"
  where
    sendRecv from fromConn to toConn body = do
      (mId, _) <- A.sendMessage from fromConn PQEncOn SMP.noMsgFlags body
      get from ##> ("", fromConn, SENT mId)
      rId <- get to >>= \case
        ("", c, Msg' rId _ body') | c == toConn && body' == body -> pure rId
        r -> liftIO $ expectationFailure ("unexpected event: " <> show r) >> pure 0
      ackMessage to toConn rId Nothing

#endif
#if !defined(dbPostgres)
-- | Both devices confirm each other (the user confirmed the code on both): each sends its confirmation
-- (LMConfirmed), and each records the other's before it asks for a connection.
confirmDevices :: AgentClient -> ConnId -> AgentClient -> ConnId -> ExceptT AgentErrorType IO ()
confirmDevices a1 d2 a2 d1 = do
  A.prepareDeviceConnection a1 d2
  A.prepareDeviceConnection a2 d1
  setDeviceConnection a1 d2
  setDeviceConnection a2 d1
  confirmedSent a1 d2
  confirmedSent a2 d1
  liftIO $ threadDelay 300000
  where
    -- the SENT of LMConfirmed; a QCONT of the device connection before it is skipped (a setup message that met the
    -- full queue, as in fillMsgSent, with msgQueueQuota = 1); any other event fails
    confirmedSent c deviceConnId =
      get c >>= \case
        ("", connId, QCONT) | connId == deviceConnId -> confirmedSent c deviceConnId
        t -> pure t =##> \case ("", connId, A.SENT _ _) -> connId == deviceConnId; _ -> False

testDeviceMessages :: HasTestEnv => IO ()
testDeviceMessages = withAgentClients2 $ \a b -> runRight_ $ do
  (aId, bId) <- makeConnection a b
  Left (A.CMD PROHIBITED _) <- tryError $ sendDeviceMessage a bId SMP.noMsgFlags "not sent"
  setDeviceConnection a bId
  -- the confirmation (LMConfirmed): the other device does not know yet that this is a device connection, it gets
  -- the envelope
  get a ##> ("", bId, SENT 2)
  receiveMsg b aId 2 "LK"
  (3, PQEncOn) <- sendDeviceMessage a bId SMP.noMsgFlags "hello"
  get a ##> ("", bId, SENT 3)
  receiveMsg b aId 3 "Chello"
  setDeviceConnection b aId
  get b ##> ("", aId, SENT 4)
  -- the first device may not have received the confirmation yet: the numbers of its messages depend on it
  (m1, PQEncOn) <- sendDeviceMessage a bId SMP.noMsgFlags "hello again"
  get a ##> ("", bId, SENT m1)
  ("", _, Msg' r_b _ "hello again") <- get b
  ackMessage b aId r_b Nothing
  (m2, PQEncOn) <- sendDeviceMessage b aId SMP.noMsgFlags "hello too"
  get b ##> ("", aId, SENT m2)
  ("", _, Msg' r_a _ "hello too") <- get a
  ackMessage a bId r_a Nothing
  -- a lease message is for the agent, not for the client: the next event is the next message
  (m3, PQEncOn) <- A.sendMessage b aId PQEncOn SMP.noMsgFlags $ smpEncode $ DMLease $ LMReq "no such connection"
  get b ##> ("", aId, SENT m3)
  (m4, PQEncOn) <- sendDeviceMessage b aId SMP.noMsgFlags "after"
  get b ##> ("", aId, SENT m4)
  ("", _, Msg' r_a _ "after") <- get a
  ackMessage a bId r_a Nothing
  -- a connection to another device is not given away
  Left (A.CMD PROHIBITED _) <- tryError $ exportConnection a bId
  pure ()

#endif
#if !defined(dbPostgres)
testReleaseConnections :: HasTestEnv => IO ()
testReleaseConnections = withAgentClients3 $ \a1 b a2 -> runRight_ $ do
  (aId, bId) <- makeConnection a1 b
  (d1, d2) <- makeConnection a1 a2
  confirmDevices a1 d2 a2 d1
  exchangeGreetings a1 bId b aId
  -- the first device stops: it gives what it has to the second device
  [bId'] <- releaseConnections a1 d2 [bId, "no such connection"]
  liftIO $ bId' `shouldBe` bId
  getL a1 d2 ##> ("", bId, LEASE False)
  getL a2 d1 ##> ("", bId, LEASE True)
  getL a1 d2 ##> ("", bId, END)
  Left (CONN NOT_HELD _) <- tryError $ A.sendMessage a1 bId PQEncOn SMP.noMsgFlags "not sent"
  sendRecv a2 d1 bId b "" aId "from the second device"
  sendRecv b "" aId a2 d1 bId "to the second device"
  -- a connection that this device does not have is not given, and a connection to a device is not given
  [] <- releaseConnections a1 d2 [bId, d2]
  -- the first device asks for it back when the user comes back
  requestConnection a1 1 bId
  getL a2 d1 ##> ("", bId, LEASE False)
  getL a1 d2 ##> ("", bId, LEASE True)
  getL a2 d1 ##> ("", bId, END)
  sendRecv a1 d2 bId b "" aId "from the first device"
  -- while the first device keeps the connection (a call), it is not given: not when asked, not when it stops
  liftIO $ keepConnection a1 bId True
  [] <- releaseConnections a1 d2 [bId]
  requestConnection a2 1 bId
  liftIO $ threadDelay 1000000
  sendRecv a1 d2 bId b "" aId "kept"
  liftIO $ keepConnection a1 bId False
  requestConnection a2 1 bId
  getL a1 d2 ##> ("", bId, LEASE False)
  getL a2 d1 ##> ("", bId, LEASE True)
  getL a1 d2 ##> ("", bId, END)
  sendRecv a2 d1 bId b "" aId "given after the call"
  -- a device that asked for the connection and got it keeps it until it sent: the request of the other device
  -- is granted after that, without another request
  requestConnection a1 1 bId
  getL a2 d1 ##> ("", bId, LEASE False)
  getL a1 d2 ##> ("", bId, LEASE True)
  getL a2 d1 ##> ("", bId, END)
  requestConnection a2 1 bId
  liftIO $ threadDelay 1500000
  sendRecv a1 d2 bId b "" aId "sent before it is given"
  getL a1 d2 ##> ("", bId, LEASE False)
  getL a2 d1 ##> ("", bId, LEASE True)
  getL a1 d2 ##> ("", bId, END)
  sendRecv a2 d1 bId b "" aId "given after the send"
  where
    getL c deviceConn =
      get c >>= \case
        ("", cId, A.SENT _ _) | cId == deviceConn -> getL c deviceConn
        r -> pure r
    sendRecv from fromDev fromConn to toDev toConn body = do
      (mId, _) <- A.sendMessage from fromConn PQEncOn SMP.noMsgFlags body
      getL from fromDev =##> \case ("", cId, A.SENT mId' _) -> cId == fromConn && mId' == mId; _ -> False
      rId <- getL to toDev >>= \case
        ("", cId, Msg' rId _ body') | cId == toConn && body' == body -> pure rId
        r -> liftIO $ expectationFailure ("unexpected event: " <> show r) >> pure 0
      ackMessage to toConn rId Nothing

testDeleteUserAfterRelease :: HasTestEnv => IO ()
testDeleteUserAfterRelease = withAgentClients3 $ \a1 b a2 -> runRight_ $ do
  (aId, bId) <- makeConnection a1 b
  (d1, d2) <- makeConnection a1 a2
  confirmDevices a1 d2 a2 d1
  exchangeGreetings a1 bId b aId
  [bId'] <- releaseConnections a1 d2 [bId]
  liftIO $ bId' `shouldBe` bId
  getL a2 d1 ##> ("", bId, LEASE True)
  -- the grant is sent: the first device has nothing more to send to the second device
  waitNoWork a1 d2 (50 :: Int)
  -- the user deletes the profile on the first device, with its queues at the routers
  deleteUser a1 1 True
  liftIO $ threadDelay 2000000
  -- the connection that the second device has now still works
  sendRecv a2 d1 bId b "" aId "after the first device left"
  sendRecv b "" aId a2 d1 bId "to the device that stays"
  where
    waitNoWork c connId n = do
      work <- connectionHasWork c connId
      when work $
        if n <= 0
          then liftIO $ expectationFailure "the grant was not sent"
          else liftIO (threadDelay 100000) >> waitNoWork c connId (n - 1)
    getL c deviceConn =
      get c >>= \case
        ("", cId, A.SENT _ _) | cId == deviceConn -> getL c deviceConn
        ("", cId, END) | cId /= deviceConn -> getL c deviceConn
        r -> pure r
    sendRecv from fromDev fromConn to toDev toConn body = do
      (mId, _) <- A.sendMessage from fromConn PQEncOn SMP.noMsgFlags body
      getL from fromDev =##> \case ("", cId, A.SENT mId' _) -> cId == fromConn && mId' == mId; _ -> False
      rId <- getL to toDev >>= \case
        ("", cId, Msg' rId _ body') | cId == toConn && body' == body -> pure rId
        r -> liftIO $ expectationFailure ("unexpected event: " <> show r) >> pure 0
      ackMessage to toConn rId Nothing

testRequestConnection :: HasTestEnv => IO ()
testRequestConnection = withAgentClients3 $ \a1 b a2 -> runRight_ $ do
  (aId, bId) <- makeConnection a1 b
  (d1, d2) <- makeConnection a1 a2
  confirmDevices a1 d2 a2 d1
  exchangeGreetings a1 bId b aId
  -- the second device asks for the connection that it never had
  requestConnection a2 1 bId
  getL a1 d2 ##> ("", bId, LEASE False)
  getL a2 d1 ##> ("", bId, LEASE True)
  getL a1 d2 ##> ("", bId, END)
  Left (CONN NOT_HELD _) <- tryError $ A.sendMessage a1 bId PQEncOn SMP.noMsgFlags "not sent"
  sendRecv a2 d1 bId b "" aId "from the second device"
  sendRecv b "" aId a2 d1 bId "to the second device"
  -- a request to the device that does not hold the connection is ignored, and the holder does not ask
  requestConnection a2 1 bId
  -- and back
  requestConnection a1 1 bId
  getL a2 d1 ##> ("", bId, LEASE False)
  getL a1 d2 ##> ("", bId, LEASE True)
  getL a2 d1 ##> ("", bId, END)
  sendRecv a1 d2 bId b "" aId "from the first device"
  sendRecv b "" aId a1 d2 bId "to the first device"
  -- the epochs: each grant allocated a new one
  ConnLease {holds = holds1, epoch = epoch1} <- liftIO $ withTransaction (store $ agentEnv a1) (`getConnLease` bId)
  ConnLease {holds = holds2, epoch = epoch2} <- liftIO $ withTransaction (store $ agentEnv a2) (`getConnLease` bId)
  liftIO $ do
    (holds1, holds2) `shouldBe` (True, False)
    epochN epoch1 `shouldBe` 2
    epoch1 `shouldBe` epoch2
  -- the logs of the two devices, merged by time: one holder at a time, and every grant is accepted before the next
  log1 <- liftIO $ withTransaction (store $ agentEnv a1) (`getLeaseLog` bId)
  log2 <- liftIO $ withTransaction (store $ agentEnv a2) (`getLeaseLog` bId)
  liftIO $ do
    map logEvent log1 `shouldBe` [LLGranted, LLAccepted]
    map logEvent log2 `shouldBe` [LLAccepted, LLGranted]
    let merged = sortOn (logTs . snd) $ map ("a1" :: String,) log1 <> map ("a2",) log2
    map (\(d, LeaseLogEntry {logEvent, logEpoch}) -> (d, logEvent, epochN logEpoch)) merged
      `shouldBe` [("a1", LLGranted, 1), ("a2", LLAccepted, 1), ("a2", LLGranted, 2), ("a1", LLAccepted, 2)]
  where
    -- the next event, other than the delivery of the agent's own lease messages to the other device
    getL c deviceConn =
      get c >>= \case
        ("", cId, A.SENT _ _) | cId == deviceConn -> getL c deviceConn
        r -> pure r
    sendRecv from fromDev fromConn to toDev toConn body = do
      (mId, _) <- A.sendMessage from fromConn PQEncOn SMP.noMsgFlags body
      getL from fromDev =##> \case ("", cId, A.SENT mId' _) -> cId == fromConn && mId' == mId; _ -> False
      rId <- getL to toDev >>= \case
        ("", cId, Msg' rId _ body') | cId == toConn && body' == body -> pure rId
        r -> liftIO $ expectationFailure ("unexpected event: " <> show r) >> pure 0
      ackMessage to toConn rId Nothing

-- A message that was sent stays in the store until its receipt comes (or for 21 days), and it is part of the snapshot
-- that a grant carries. The test prints what the snapshot grows by for each such message, gives the connection, and
-- checks that a receipt that comes to the new holder is matched with the message that the other device sent.
-- The first n messages are sent. The other messages are not sent: their rows are written to the store of the first
-- device as copies of the rows of the last message that was sent, with IDs that the connection does not reach.
-- The router of the tests keeps 4 messages of a queue: a grant of more parts waits for the device that reads it.
testGrantSize :: HasTestEnv => Int -> Int -> IO ()
testGrantSize n notSent = withAgentClients3 $ \a1 b a2 -> runRight_ $ do
  (aId, bId) <- makeConnection a1 b
  (d1, d2) <- makeConnection a1 a2
  confirmDevices a1 d2 a2 d1
  exchangeGreetings a1 bId b aId
  (size0, tables0, delivered0) <- liftIO $ snapshotSize a1 bId
  -- the contact sends no receipts; it acknowledges the last message after the connection was given
  forM_ ([1 .. n - 1] :: [Int]) $ \i -> do
    _ <- send a1 d2 bId $ msg i
    rId <- receive b "" aId $ msg i
    ackMessage b aId rId Nothing
  lastId <- send a1 d2 bId $ msg n
  lastRId <- receive b "" aId $ msg n
  liftIO $ insertDeliveredCopies a1 bId lastId notSent
  (size, tables, delivered) <- liftIO $ snapshotSize a1 bId
  let perMsg = fromIntegral (size - size0) / fromIntegral (n + notSent) :: Double
  liftIO $ do
    putStrLn $ "DIAG grant size: snapshot of " <> show size0 <> " bytes, " <> show size <> " bytes after " <> show (n + notSent) <> " messages without receipts: " <> show perMsg <> " bytes a message, " <> show ((size + grantPartSize - 1) `div` grantPartSize) <> " parts"
    putStrLn $ "DIAG grant size before (table, rows, bytes): " <> show tables0 <> ", in the short form " <> show delivered0
    putStrLn $ "DIAG grant size after (table, rows, bytes): " <> show tables <> ", in the short form " <> show delivered
  t0 <- liftIO getCurrentTime
  requestConnection a2 1 bId
  -- the events of the first device are read while the second device waits: its queue of events is short
  liftIO $ concurrently_ (leaseEvts a1 d2 bId [LEASE False, END]) (leaseEvts a2 d1 bId [LEASE True])
  t1 <- liftIO getCurrentTime
  liftIO $ putStrLn $ "DIAG grant size: given in " <> show (diffUTCTime t1 t0)
  -- the receipt of a message that the first device sent comes to the second device
  ackMessage b aId lastRId $ Just ""
  rcptId <-
    getL a2 d1 >>= \case
      ("", cId, Rcvd' rcptId mId) | cId == bId && mId == lastId -> pure rcptId
      r -> liftIO $ expectationFailure ("unexpected event: " <> show r) >> pure 0
  ackMessage a2 bId rcptId Nothing
  (_, tables', delivered') <- liftIO $ snapshotSize a2 bId
  liftIO $ (subtract 1 . (+ delivered) <$> sndRows tables) `shouldBe` ((+ delivered') <$> sndRows tables')
  _ <- send a2 d1 bId "from the second device"
  rId <- receive b "" aId "from the second device"
  ackMessage b aId rId Nothing
  _ <- send b "" aId "to the second device"
  rId' <- receive a2 d1 bId "to the second device"
  ackMessage a2 bId rId' Nothing
  liftIO $ perMsg `shouldSatisfy` (< 70)
  where
    msg :: Int -> ByteString
    msg i = "message " <> bshow i
    sndRows tables = lookup "snd_messages" [(t, rows) | (t, rows, _) <- tables]
    snapshotSize :: AgentClient -> ConnId -> IO (Int, [(T.Text, Int, Int)], Int)
    snapshotSize c connId =
      withTransaction (store $ agentEnv c) (`exportConnSnapshot` connId) >>= \case
        Right s@(ConnSnapshot _ _ _ _ ts delivered _) -> pure (B.length $ smpEncode s, [(t, length rs, B.length $ smpEncode st) | st@(SnapTable t _ rs) <- ts], length delivered)
        Left e -> expectationFailure ("snapshot: " <> show e) >> pure (0, [], 0)
    -- the next event, other than the events of the connection to the other device
    getL :: MonadIO m => AgentClient -> ConnId -> m (AEntityTransmission 'AEConn)
    getL c deviceConn =
      get c >>= \case
        ("", cId, _) | cId == deviceConn -> getL c deviceConn
        r -> pure r
    leaseEvts :: AgentClient -> ConnId -> ConnId -> [AEvent 'AEConn] -> IO ()
    leaseEvts c deviceConn conn evts =
      forM_ evts $ \evt -> timeout 180_000000 (getL c deviceConn) >>= (`shouldBe` Just ("", conn, evt))
    send from fromDev conn body = do
      (mId, _) <- A.sendMessage from conn PQEncOn SMP.noMsgFlags body
      getL from fromDev =##> \case ("", cId, A.SENT mId' _) -> cId == conn && mId' == mId; _ -> False
      pure mId
    receive to toDev conn body =
      getL to toDev >>= \case
        ("", cId, Msg' rId _ body') | cId == conn && body' == body -> pure rId
        r -> liftIO $ expectationFailure ("unexpected event: " <> show r) >> pure 0

-- Rows of messages that were delivered and have no receipt, written to the store as copies of the rows of a message
-- that was sent and delivered, with IDs that the connection does not reach.
insertDeliveredCopies :: AgentClient -> ConnId -> AgentMsgId -> Int -> IO ()
insertDeliveredCopies c connId lastId notSent =
  withTransaction (store $ agentEnv c) $ \db ->
    forM_ ([1 .. notSent] :: [Int]) $ \i -> do
      let msgId = 1000000 + fromIntegral i :: Int64
      DB.execute
        db
        "INSERT INTO messages (conn_id, internal_id, internal_ts, internal_snd_id, msg_type, msg_flags, msg_body, pq_encryption) SELECT conn_id, ?, internal_ts, ?, msg_type, msg_flags, msg_body, pq_encryption FROM messages WHERE conn_id = ? AND internal_id = ?"
        (msgId, msgId, connId, lastId)
      DB.execute
        db
        "INSERT INTO snd_messages (conn_id, internal_snd_id, internal_id, internal_hash, previous_msg_hash) SELECT conn_id, ?, ?, internal_hash, previous_msg_hash FROM snd_messages WHERE conn_id = ? AND internal_id = ?"
        (msgId, msgId, connId, lastId)

-- A message that was received leaves its hash for 21 days (encrypted_rcv_message_hashes): by it the device knows a
-- message that the router delivers again, and does not report it as an error of the ratchet. The test prints what
-- the snapshot grows by for each received message, gives the connection, and checks that the second device has the
-- same hashes with the same times and that it is silent about a message that the router delivers again. For that the
-- client of the first device does not acknowledge the last message (it stays at the router), and its row is deleted
-- from the store of the first device, as when the acknowledgement of the client was lost on its way to the router:
-- only the hash says that the message was received.
testGrantRcvHashes :: HasTestEnv => Int -> IO ()
testGrantRcvHashes n = withAgentClients3 $ \a1 b a2 -> runRight_ $ do
  (aId, bId) <- makeConnection a1 b
  (d1, d2) <- makeConnection a1 a2
  confirmDevices a1 d2 a2 d1
  exchangeGreetings a1 bId b aId
  (size0, short0, rows0) <- liftIO $ snapshotSize a1 bId
  forM_ ([1 .. n - 1] :: [Int]) $ \i -> do
    send b "" aId $ msg i
    rId <- receive a1 d2 bId $ msg i
    ackMessage a1 bId rId Nothing
  send b "" aId $ msg n
  lastRId <- receive a1 d2 bId $ msg n
  liftIO $ withTransaction (store $ agentEnv a1) $ \db ->
    DB.execute db "DELETE FROM messages WHERE conn_id = ? AND internal_id = ?" (bId, lastRId)
  (size, short, rows) <- liftIO $ snapshotSize a1 bId
  let perMsg = fromIntegral (size - size0) / fromIntegral n :: Double
  liftIO $ putStrLn $ "DIAG rcv hashes: snapshot of " <> show size0 <> " bytes (" <> show short0 <> " hashes in the short form, " <> show rows0 <> " as rows), " <> show size <> " bytes (" <> show short <> ", " <> show rows <> ") after " <> show n <> " received messages: " <> show perMsg <> " bytes a message"
  hashes1 <- liftIO $ hashRows a1 bId
  requestConnection a2 1 bId
  liftIO $ concurrently_ (leaseEvts a1 d2 bId [LEASE False, END]) (leaseEvts a2 d1 bId [LEASE True])
  hashes2 <- liftIO $ hashRows a2 bId
  liftIO $ do
    length hashes1 `shouldSatisfy` (>= n)
    hashes2 `shouldBe` hashes1
  -- the router delivers the last message again, to the second device: its hash is known, so there is no event
  -- before the next message
  send b "" aId "after"
  rId <- receive a2 d1 bId "after"
  ackMessage a2 bId rId Nothing
  liftIO $ do
    short - short0 `shouldBe` n
    rows `shouldBe` 0
    perMsg `shouldSatisfy` (< 45)
  where
    msg :: Int -> ByteString
    msg i = "message " <> bshow i
    -- the size of the snapshot, the hashes in the short form, the hashes as rows of the table
    snapshotSize :: AgentClient -> ConnId -> IO (Int, Int, Int)
    snapshotSize c connId =
      withTransaction (store $ agentEnv c) (`exportConnSnapshot` connId) >>= \case
        Right s@(ConnSnapshot _ _ _ _ ts _ hs) -> pure (B.length $ smpEncode s, length hs, sum [length rs | SnapTable t _ rs <- ts, t == "encrypted_rcv_message_hashes"])
        Left e -> expectationFailure ("snapshot: " <> show e) >> pure (0, 0, 0)
    hashRows :: AgentClient -> ConnId -> IO [(ByteString, T.Text)]
    hashRows c connId =
      withTransaction (store $ agentEnv c) $ \db ->
        DB.query db "SELECT hash, created_at FROM encrypted_rcv_message_hashes WHERE conn_id = ? AND length(hash) > ? ORDER BY hash, created_at" (connId, 0 :: Int)
    -- the next event, other than the events of the connection to the other device
    getL :: MonadIO m => AgentClient -> ConnId -> m (AEntityTransmission 'AEConn)
    getL c deviceConn =
      get c >>= \case
        ("", cId, _) | cId == deviceConn -> getL c deviceConn
        r -> pure r
    leaseEvts :: AgentClient -> ConnId -> ConnId -> [AEvent 'AEConn] -> IO ()
    leaseEvts c deviceConn conn evts =
      forM_ evts $ \evt -> timeout 60_000000 (getL c deviceConn) >>= (`shouldBe` Just ("", conn, evt))
    send from fromDev conn body = do
      (mId, _) <- A.sendMessage from conn PQEncOn SMP.noMsgFlags body
      getL from fromDev =##> \case ("", cId, A.SENT mId' _) -> cId == conn && mId' == mId; _ -> False
    receive to toDev conn body =
      getL to toDev >>= \case
        ("", cId, Msg' rId _ body') | cId == conn && body' == body -> pure rId
        r -> liftIO $ expectationFailure ("unexpected event: " <> show r) >> pure 0

-- A grant of more parts than the router keeps in a queue (4 messages in the tests, 128 at the routers), to a device
-- that is offline. The first device gives the connection (as it does when it stops), the router takes the first
-- parts and refuses the next one (QUOTA): the first device waits. Until the second device comes back no device
-- holds the connection: the first device cannot send, and what the contact sends waits at its router. When the
-- second device comes back it reads the parts, the first device sends the rest (it goes on when the second device
-- tells it that the queue was read, QCONT; without that it would try again after 5 minutes), and the second device
-- holds the connection, gets what the contact sent in the meantime, sends and receives.
-- With restartSender the first device is stopped and started again while its parts wait: it does not put the parts
-- of the grant into the queue again (E9g2: the grant records the message with its last part, resumeLeaseGrants
-- reads it), so the same count of messages waits for the second device after the start as before the stop, and the
-- second device gets the grant once.
-- With expire and restartSender the parts that wait on the first device are deleted from its store before it is
-- stopped, as the expiry deletes them (the time that a message waits at QUOTA is 7 days by default), and before the
-- agent sent the grant again (it does that in the same run since E9g2b; a stop between the two leaves this state):
-- the grant stays. The device that is started again finds the grant without the message of its last part and puts
-- all parts into the queue again; the second device gets the first parts twice and accepts the grant once.
-- With expire and without restartSender the parts expire on the running device (5 s at QUOTA for this device here):
-- it puts all parts of the grant into the queue again in the same run (E9g2b; before, the grant counted as queued
-- until the next start, and no device held the conversation), and the second device accepts the grant once.
testGrantOffline :: HasTestEnv => Int -> Bool -> IO ()
testGrantOffline notSent restartSender = testGrantOffline' notSent restartSender False

testGrantOffline' :: HasTestEnv => Int -> Bool -> Bool -> IO ()
testGrantOffline' notSent restartSender expire =
  withAgent 2 agentCfg initAgentServers testDB2 $ \b ->
    if restartSender
      then do
        conns <- withAgent 1 agentCfg initAgentServers testDB $ \a1 -> offlinePhase a1 b
        withAgent 1 agentCfg initAgentServers testDB $ \a1 -> onlinePhase a1 b conns
      else do
        let cfg1 = if expire then agentCfg {quotaExceededTimeout = 5, messageRetryInterval = fastMessageRetryInterval} else agentCfg
        withAgent 1 cfg1 initAgentServers testDB $ \a1 -> offlinePhase a1 b >>= onlinePhase a1 b
  where
    offlinePhase :: AgentClient -> AgentClient -> IO ((ConnId, ConnId, ConnId, ConnId), Int)
    offlinePhase a1 b = do
      conns@(aId, bId, _, d2) <- withAgent 3 agentCfg initAgentServers testDB3 $ \a2 -> runRight $ do
        (aId, bId) <- makeConnection a1 b
        (d1, d2) <- makeConnection a1 a2
        confirmDevices a1 d2 a2 d1
        exchangeGreetings a1 bId b aId
        -- a message that gets no receipt, and the rows of notSent more: the snapshot is 61 bytes larger for each
        (lastId, _) <- A.sendMessage a1 bId PQEncOn SMP.noMsgFlags "no receipt"
        getL a1 d2 =##> \case ("", c, A.SENT mId _) -> c == bId && mId == lastId; _ -> False
        rId <-
          get b >>= \case
            ("", c, Msg' rId _ "no receipt") | c == aId -> pure rId
            r -> liftIO $ expectationFailure ("unexpected event: " <> show r) >> pure 0
        ackMessage b aId rId Nothing
        liftIO $ insertDeliveredCopies a1 bId lastId notSent
        liftIO $ threadDelay 500000
        pure (aId, bId, d1, d2)
      -- the second device is offline; the first device gives the connection to it
      size <-
        withTransaction (store $ agentEnv a1) (`exportConnSnapshot` bId) >>= \case
          Right s -> pure $ B.length $ smpEncode s
          Left e -> expectationFailure ("snapshot: " <> show e) >> pure 0
      let nParts = (size + grantPartSize - 1) `div` grantPartSize
      putStrLn $ "DIAG grant offline: snapshot of " <> show size <> " bytes, " <> show nParts <> " parts"
      nParts `shouldSatisfy` (> 8)
      runRight_ $ do
        [bId'] <- releaseConnections a1 d2 [bId]
        liftIO $ bId' `shouldBe` bId
      -- the first device does not hold the connection any more, and the router refused a part: the queue is full
      timeout 60_000000 (waitEvts a1 [isLease bId False, isQuota d2]) `shouldReturn` Just ()
      runRight_ $ do
        -- no device holds the connection: the first device does not send, the grant waits to be sent
        Left (CONN NOT_HELD _) <- tryError $ A.sendMessage a1 bId PQEncOn SMP.noMsgFlags "not sent"
        leases <- connectionLeases a1 1
        liftIO $ lookup bId leases `shouldBe` Just False
        work <- connectionHasWork a1 d2
        liftIO $ work `shouldBe` True
        -- the contact sends: the message waits at the router
        (mId, _) <- A.sendMessage b aId PQEncOn SMP.noMsgFlags "while no device holds"
        get b =##> \case ("", c, A.SENT mId' _) -> c == aId && mId' == mId; _ -> False
      -- the parts that the router did not take wait on the first device
      waiting <- deliveriesTo a1 d2
      putStrLn $ "DIAG grant offline: " <> show waiting <> " messages wait for the second device"
      waiting `shouldSatisfy` (\n -> n > 0 && n < nParts)
      case (expire, restartSender) of
        (True, True) -> do
          -- the parts that wait are deleted as the expiry deletes them (the delivery and the message), here before
          -- the agent stops; the grant stays, and after the start all its parts wait: the queue at the router is
          -- still full
          deleteDeliveries a1 d2
          deliveriesTo a1 d2 `shouldReturn` 0
          runRight (connectionHasWork a1 d2) `shouldReturn` True
          pure (conns, nParts)
        (True, False) -> do
          -- check 1: all parts are in the queue, and the grant records the message with its last part
          Just last0 <- grantLastMsg a1 bId
          -- check 2: the parts that wait expire (the events are read: the delivery reports each try), and the
          -- agent puts all parts into the queue again, in this run: the grant records a later message
          withAsync (drain a1) $ \_ -> waitGrantAgain a1 bId last0 (600 :: Int)
          -- check 3: the grant is still not sent, the device has work
          runRight (connectionHasWork a1 d2) `shouldReturn` True
          pure (conns, nParts)
        _ -> pure (conns, waiting)
    -- the deliveries of the messages for the device and the messages, as deleteSndMsgDelivery deletes them
    deleteDeliveries :: AgentClient -> ConnId -> IO ()
    deleteDeliveries c deviceConn =
      withTransaction (store $ agentEnv c) $ \db -> do
        ids <- DB.query db "SELECT internal_id FROM snd_message_deliveries WHERE conn_id = ?" (Only deviceConn) :: IO [Only Int64]
        forM_ ids $ \(Only i) -> do
          DB.execute db "DELETE FROM snd_message_deliveries WHERE conn_id = ? AND internal_id = ?" (deviceConn, i)
          DB.execute db "DELETE FROM messages WHERE conn_id = ? AND internal_id = ?" (deviceConn, i)
    -- the message of the device connection with the last part of the grant of the connection (E9g2)
    grantLastMsg :: AgentClient -> ConnId -> IO (Maybe Int64)
    grantLastMsg c conn =
      withTransaction (store $ agentEnv c) $ \db ->
        (DB.query db "SELECT last_msg_id FROM lease_grants WHERE conn_id = ?" (Only conn) :: IO [Only (Maybe Int64)]) >>= \case
          Only m : _ -> pure m
          _ -> pure Nothing
    waitGrantAgain :: AgentClient -> ConnId -> Int64 -> Int -> IO ()
    waitGrantAgain c conn last0 n = do
      last_ <- grantLastMsg c conn
      unless (maybe False (> last0) last_) $
        if n <= 0
          then expectationFailure "check 2: the parts of the grant were not put into the queue again"
          else threadDelay 100000 >> waitGrantAgain c conn last0 (n - 1)
    -- the messages for the device that are not sent yet
    deliveriesTo :: AgentClient -> ConnId -> IO Int
    deliveriesTo c deviceConn =
      withTransaction (store $ agentEnv c) $ \db ->
        sum . map fromOnly <$> (DB.query db "SELECT COUNT(1) FROM snd_message_deliveries WHERE conn_id = ?" (Only deviceConn) :: IO [Only Int])
    onlinePhase :: AgentClient -> AgentClient -> ((ConnId, ConnId, ConnId, ConnId), Int) -> IO ()
    onlinePhase a1 b ((aId, bId, _, d2), waiting) =
      -- the events of the first device are read all the time: its queue of events is short
      withAsync (drain a1) $ \_ -> do
        when restartSender $ runRight_ $ subscribeAllConnections a1 False Nothing
        -- the second device stays offline for some seconds more: the grant is still not sent
        threadDelay 3000000
        runRight (connectionHasWork a1 d2) `shouldReturn` True
        -- a device that was started again did not put the parts into the queue a second time; the parts that
        -- expired before it was stopped are all in the queue again. A device that runs on puts them there again
        -- every 5 s here: the count is not fixed.
        when (restartSender || not expire) $ deliveriesTo a1 d2 `shouldReturn` waiting
        withAgent 3 agentCfg initAgentServers testDB3 $ \a2 -> do
          t0 <- getCurrentTime
          runRight_ $ subscribeAllConnections a2 False Nothing
          timeout 180_000000 (untilEvt a2 $ isLease bId True) `shouldReturn` Just ()
          t1 <- getCurrentTime
          putStrLn $ "DIAG grant offline: the second device has the connection " <> show (diffUTCTime t1 t0) <> " after it came back"
          -- what the contact sent while no device had the connection
          Just rId <- timeout 60_000000 $ untilMsg a2 bId "while no device holds"
          runRight_ $ ackMessage a2 bId rId Nothing
          sendRecv a2 bId b aId "from the second device"
          sendRecv b aId a2 bId "to the second device"
          -- the first device sent all parts
          waitNoWork a1 d2 (600 :: Int)
          threadDelay 1000000
          log1 <- withTransaction (store $ agentEnv a1) (`getLeaseLog` bId)
          log2 <- withTransaction (store $ agentEnv a2) (`getLeaseLog` bId)
          putStrLn $ "DIAG grant offline: log of the first device " <> show (map logEvent log1) <> ", of the second device " <> show (map logEvent log2)
          grantEvts log1 `shouldBe` [LLGranted]
          -- the grant came once, also from a device that was started again: one accept, no reject
          grantEvts log2 `shouldBe` [LLAccepted]
          -- the second device still holds the connection
          leases <- runRight $ connectionLeases a2 1
          lookup bId leases `shouldBe` Just True
          sendRecv a2 bId b aId "after the grant was sent"
    drain :: AgentClient -> IO ()
    drain c = forever $ void $ pGet' c False
    isLease :: ConnId -> Bool -> ATransmission -> Bool
    isLease conn h = \case
      ("", c, AEvt _ (LEASE h')) -> c == conn && h' == h
      _ -> False
    isQuota :: ConnId -> ATransmission -> Bool
    isQuota conn = \case
      ("", c, AEvt _ (MWARN _ (SMP _ QUOTA))) -> c == conn
      _ -> False
    -- waits for an event for each of the conditions, in any order; other events are dropped (MWARN is not)
    waitEvts :: AgentClient -> [ATransmission -> Bool] -> IO ()
    waitEvts _ [] = pure ()
    waitEvts c ps = do
      t <- pGet' c False
      let (no, rest) = break ($ t) ps
      waitEvts c $ no <> drop 1 rest
    untilEvt :: AgentClient -> (ATransmission -> Bool) -> IO ()
    untilEvt c p = pGet c >>= \t -> unless (p t) (untilEvt c p)
    untilMsg :: AgentClient -> ConnId -> MsgBody -> IO AgentMsgId
    untilMsg c conn body =
      pGet c >>= \case
        ("", cId, AEvt SAEConn (Msg' rId _ body')) | cId == conn && body' == body -> pure rId
        _ -> untilMsg c conn body
    sendRecv :: AgentClient -> ConnId -> AgentClient -> ConnId -> MsgBody -> IO ()
    sendRecv from fromConn to toConn body = do
      (mId, _) <- runRight $ A.sendMessage from fromConn PQEncOn SMP.noMsgFlags body
      timeout 60_000000 (untilEvt from $ \case ("", c, AEvt _ (A.SENT mId' _)) -> c == fromConn && mId' == mId; _ -> False) `shouldReturn` Just ()
      Just rId <- timeout 60_000000 $ untilMsg to toConn body
      runRight_ $ ackMessage to toConn rId Nothing
    waitNoWork c connId n = do
      work <- runRight $ connectionHasWork c connId
      when work $
        if n <= 0
          then expectationFailure "the grant was not sent"
          else threadDelay 100000 >> waitNoWork c connId (n - 1)
    grantEvts :: [LeaseLogEntry] -> [LeaseLogEvent]
    grantEvts l = [e | LeaseLogEntry {logEvent = e} <- l, isGrantEvt e]
    isGrantEvt = \case
      LLGranted -> True
      LLAccepted -> True
      LLRejected -> True
      _ -> False
    getL :: MonadIO m => AgentClient -> ConnId -> m (AEntityTransmission 'AEConn)
    getL c deviceConn =
      get c >>= \case
        ("", cId, _) | cId == deviceConn -> getL c deviceConn
        r -> pure r

-- The devices belong to one user (profile) of the agent. The second device is a device of user 1 of the first:
-- it does not get a connection of user 2, and user 2 sends and receives whatever happens to the devices of user 1,
-- also after user 1 is deleted without its queues (its device records must not close the fence of user 2).
testDevicesPerUser :: HasTestEnv => IO ()
testDevicesPerUser = withAgentClients3 $ \a1 b a2 -> runRight_ $ do
  (d1, d2) <- makeConnection a1 a2
  confirmDevices a1 d2 a2 d1
  user2 <- createUser a1 False [noAuthSrvCfg testSMPServer] [noAuthSrvCfg testXFTPServer]
  (aId, bId) <- makeConnectionForUsers a1 user2 b 1
  exchangeGreetings a1 bId b aId
  -- the device of user 1 asks for the connection of user 2: it is not given
  (mId, PQEncOn) <- A.sendMessage a2 d1 PQEncOn SMP.noMsgFlags $ smpEncode $ DMLease $ LMReq bId
  get a2 ##> ("", d1, SENT mId)
  (mId', PQEncOn) <- sendDeviceMessage a2 d1 SMP.noMsgFlags "after the request"
  get a2 ##> ("", d1, SENT mId')
  ("", _, Msg' rId _ "after the request") <- get a1
  ackMessage a1 d2 rId Nothing
  sendRecv a1 bId b aId "user 2 has the connection"
  -- a request of user 2 does not go to the device of user 1
  requestConnection a1 user2 bId
  sendRecv b aId a1 bId "to user 2"
  -- user 1 is deleted without its queues
  deleteUser a1 1 False
  sendRecv a1 bId b aId "after user 1 was deleted"
  sendRecv b aId a1 bId "and back"
  where
    sendRecv from fromConn to toConn body = do
      (mId, _) <- A.sendMessage from fromConn PQEncOn SMP.noMsgFlags body
      get from =##> \case ("", cId, A.SENT mId' _) -> cId == fromConn && mId' == mId; _ -> False
      rId <- get to >>= \case
        ("", cId, Msg' rId _ body') | cId == toConn && body' == body -> pure rId
        r -> liftIO $ expectationFailure ("unexpected event: " <> show r) >> pure 0
      ackMessage to toConn rId Nothing

-- A device connection is prepared when it is made: the devices exchange messages in the envelope.
-- A device takes part in the leases only after the user confirmed it.
testPreparedDevice :: HasTestEnv => IO ()
testPreparedDevice = withAgentClients3 $ \a1 b a2 -> runRight_ $ do
  (aId, bId) <- makeConnection a1 b
  (d1, d2) <- makeConnection a1 a2
  A.prepareDeviceConnection a1 d2
  A.prepareDeviceConnection a2 d1
  exchangeGreetings a1 bId b aId
  (mId, PQEncOn) <- sendDeviceMessage a2 d1 SMP.noMsgFlags "hello"
  get a2 ##> ("", d1, SENT mId)
  ("", _, Msg' rId _ "hello") <- get a1
  ackMessage a1 d2 rId Nothing
  -- there is no confirmed device to ask
  requestConnection a2 1 bId
  -- the second device confirmed the first, the first did not confirm the second: its request is ignored
  setDeviceConnection a2 d1
  requestConnection a2 1 bId
  get a2 =##> \case ("", c, A.SENT _ _) -> c == d1; _ -> False
  liftIO $ threadDelay 500000
  liftIO $ noMessages a1 "the request of a device that is not confirmed must be ignored"
  (mId', _) <- A.sendMessage a1 bId PQEncOn SMP.noMsgFlags "still the holder"
  get a1 ##> ("", bId, A.SENT mId' Nothing)
  get b =##> \case ("", c, Msg' _ _ "still the holder") -> c == aId; _ -> False
  -- confirmed on both devices: the next request is granted
  setDeviceConnection a1 d2
  get a1 =##> \case ("", c, A.SENT _ _) -> c == d2; _ -> False
  liftIO $ threadDelay 300000
  requestConnection a2 1 bId
  getL a1 d2 ##> ("", bId, LEASE False)
  getL a2 d1 ##> ("", bId, LEASE True)
  where
    getL c deviceConn =
      get c >>= \case
        ("", cId, A.SENT _ _) | cId == deviceConn -> getL c deviceConn
        r -> pure r

-- A device that the other device did not confirm yet does not take a connection by force: the other device drops
-- its notice (it ignores the lease messages of a device that it did not confirm) and would go on sending (E8, #199
-- comment 521).
testUnconfirmedNoForce :: HasTestEnv => IO ()
testUnconfirmedNoForce = withAgentClients3 $ \a1 b a2 -> runRight_ $ do
  (aId, bId) <- makeConnection a1 b
  (d1, d2) <- makeConnection a1 a2
  A.prepareDeviceConnection a1 d2
  A.prepareDeviceConnection a2 d1
  exchangeGreetings a1 bId b aId
  -- the second device confirmed the first, the first did not confirm the second
  setDeviceConnection a2 d1
  get a2 =##> \case ("", c, A.SENT _ _) -> c == d1; _ -> False
  Left (A.CMD PROHIBITED _) <- tryError $ takeConnectionForced a2 1 bId
  -- confirmed on both: it can
  setDeviceConnection a1 d2
  get a1 =##> \case ("", c, A.SENT _ _) -> c == d2; _ -> False
  liftIO $ threadDelay 300000
  -- (the second device has no such connection: there is nothing to take)
  False <- takeConnectionForced a2 1 bId
  pure ()

-- The connection between the devices is on the first router and the connection to the peer on the second.
-- While the first router is down, the holder cannot know that the other device did not take the connection:
-- it does not send to the peer and does not read what the peer sent.
testLeaseFence :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testLeaseFence ps@(t, ASType qsType _) =
  withSmpServerConfigOn t (cfgS2QS qsType) testPort2 $ \_ ->
    withAgent 1 aCfg initAgentServers testDB $ \a1 ->
      withAgent 2 agentCfg initAgentServers {smp = userServers [testSMPServer2]} testDB2 $ \b ->
        withAgent 3 aCfg initAgentServers testDB3 $ \a2 -> do
          (aId, bId, d2) <- withSmpServerStoreLogOn ps testPort $ \_ -> runRight $ do
            (d1, d2) <- makeConnection a1 a2
            confirmDevices a1 d2 a2 d1
            liftIO $ setProtocolServers a1 1 [noAuthSrvCfg testSMPServer2]
            (aId, bId) <- makeConnection a1 b
            exchangeGreetings a1 bId b aId
            pure (aId, bId, d2)
          nGet a1 =##> \case ("", "", DOWN _ cs) -> cs == [d2]; _ -> False
          -- the last confirmation expires
          threadDelay 2500000
          (mId, mId') <- runRight $ do
            (mId, _) <- A.sendMessage a1 bId PQEncOn SMP.noMsgFlags "held back"
            (mId', _) <- A.sendMessage b aId PQEncOn SMP.noMsgFlags "not read"
            get b =##> \case ("", c, A.SENT m _) -> c == aId && m == mId'; _ -> False
            pure (mId, mId')
          threadDelay 1500000
          noMessages b "the holder with the closed fence must not send"
          noMessages a1 "the holder with the closed fence must not read"
          -- the router is back: the holder confirms the device connection, then sends and reads
          withSmpServerStoreLogOn ps testPort $ \_ -> do
            getInAnyOrder
              a1
              [ \case ("", "", AEvt SAENone (UP _ cs)) -> cs == [d2]; _ -> False,
                \case ("", "", AEvt SAENone (UP _ cs)) -> cs == [bId]; _ -> False,
                \case ("", c, AEvt SAEConn (A.SENT m _)) -> c == bId && m == mId; _ -> False,
                \case ("", c, AEvt SAEConn (Msg' _ _ "not read")) -> c == bId; _ -> False
              ]
            get b =##> \case ("", c, Msg' _ _ "held back") -> c == aId; _ -> False
  where
    aCfg = agentCfg {leaseFence = FenceConfig {fenceInterval = 2, fenceGrace = 0.5}, messageRetryInterval = fastMessageRetryInterval}


-- | E9vf12: the fence of the devices of a user is closed once this device left the profile (it read its removal:
-- abandonConnections sets it, here set by setLeaseUserLeft), also for the forget of a device (userDevicesFenceOpenForget),
-- and while its device connections are still there. Before, it opened again when the removal was processed, until the
-- client read DEV_REMOVED: a step of the main device could be made from the view before the removal.
testUserDevicesFenceLeft :: HasTestEnv => IO ()
testUserDevicesFenceLeft =
  withAgent 1 agentCfg initAgentServers testDB $ \a1 ->
    withAgent 2 agentCfg initAgentServers testDB2 $ \a2 -> do
      d2 <- runRight $ do
        (d1, d2') <- makeConnection a1 a2
        confirmDevices a1 d2' a2 d1
        pure d2'
      let fenceOf = runReaderT (userDevicesFenceOpen a1 1 Nothing) (agentEnv a1)
          fenceOfExcept = runReaderT (userDevicesFenceOpen a1 1 (Just d2)) (agentEnv a1)
          forgetFenceOf = runReaderT (userDevicesFenceOpenForget a1 1 d2) (agentEnv a1)
          waitOpen :: Int -> IO Bool
          waitOpen n = fenceOf >>= \isOpen -> if isOpen || n <= 0 then pure isOpen else threadDelay 500000 >> waitOpen (n - 1)
      -- setup: the fence is open with the device connected
      waitOpen 20 >>= \isOpen -> unless isOpen $ expectationFailure "setup: the fence of the devices did not open"
      runRight_ $ setLeaseUserLeft a1 1 True
      -- check 1: closed, with and without the device connection excepted, and for a forget
      fenceOf `shouldReturn` False
      fenceOfExcept `shouldReturn` False
      forgetFenceOf `shouldReturn` False
      -- check 2: open again when the mark is taken back
      runRight_ $ setLeaseUserLeft a1 1 False
      waitOpen 20 `shouldReturn` True

-- | The fence of the devices of a user, for the client (E8, F16/F18; userDevicesFenceOpen): the user has a device
-- connection and no other connection. While the router of the device connection is up the fence is open; while it is
-- down, after the last confirmation expired, it is closed; when the router is back it is open again. A user without
-- devices has no fence. (Before: the client asked leaseFenceOpen for a connection of the user, and a user without
-- one, or with connections that the agent no longer had, counted as open.)
testUserDevicesFence :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testUserDevicesFence ps =
  withAgent 1 aCfg initAgentServers testDB $ \a1 ->
    withAgent 2 aCfg initAgentServers testDB2 $ \a2 ->
      withAgent 3 aCfg initAgentServers testDB3 $ \a3 -> do
        let fenceOf a = runReaderT (userDevicesFenceOpen a 1 Nothing) (agentEnv a)
        d2 <- withSmpServerStoreLogOn ps testPort $ \_ -> do
          d2 <- runRight $ do
            (d1, d2) <- makeConnection a1 a2
            confirmDevices a1 d2 a2 d1
            pure d2
          fenceOf a1 `shouldReturn` True
          pure d2
        nGet a1 =##> \case ("", "", DOWN _ cs) -> cs == [d2]; _ -> False
        -- the last confirmation expires
        threadDelay 2500000
        fenceOf a1 `shouldReturn` False
        -- no devices: no fence
        fenceOf a3 `shouldReturn` True
        withSmpServerStoreLogOn ps testPort $ \_ -> do
          nGet a1 =##> \case ("", "", UP _ cs) -> cs == [d2]; _ -> False
          let waitOpen :: Int -> IO Bool
              waitOpen n = fenceOf a1 >>= \isOpen -> if isOpen || n <= 0 then pure isOpen else threadDelay 500000 >> waitOpen (n - 1)
          waitOpen 20 `shouldReturn` True
  where
    aCfg = agentCfg {leaseFence = FenceConfig {fenceInterval = 2, fenceGrace = 0.5}}

-- | The user forgets a device that still runs and holds a connection (E8, the check of e9a30): this device takes the
-- connection by force. The forgotten device gets the notice of the takeover and stops holding before this device
-- holds, which happens only after the notice was accepted and the fence interval passed (R-TAKEOVER). Then this
-- device agrees new keys with the peer and they talk; the forgotten device cannot send, and its requests are ignored.
-- Before 2026-12-20 the takeover sent no notice and did not wait: both devices held, and the peer dropped the
-- messages of one of them.
-- | Another device writes to the holder all the time, and the client acknowledges each message a while after it
-- came: a message of the device is unacknowledged most of the time. The holder sends to the peer: the router
-- answered the acknowledgements that the queue was empty, and a message that came after an answer came to the
-- router after it (R-FENCE, deviceEmptyAt). Before 2026-12-20 the holder sent only in the moments when no message of a
-- device was unacknowledged (the rotation test of the chat: 25 seconds without sending or reading).
testFenceDeviceStream :: HasTestEnv => IO ()
testFenceDeviceStream =
  withAgent 1 aCfg initAgentServers testDB $ \a1 ->
    withAgent 2 agentCfg initAgentServers testDB2 $ \b ->
      withAgent 3 aCfg initAgentServers testDB3 $ \a2 -> do
        (aId, bId, d1, d2) <- runRight $ do
          (aId, bId) <- makeConnection a1 b
          (d1, d2) <- makeConnection a1 a2
          confirmDevices a1 d2 a2 d1
          exchangeGreetings a1 bId b aId
          pure (aId, bId, d1, d2)
        -- a message from the other device every 1.5 s, acknowledged 1.3 s after it came
        sender <- async $ forM_ ([1 .. 16] :: [Int]) $ \i -> runRight_ (void $ sendDeviceMessage a2 d1 SMP.noMsgFlags ("device " <> bshow i)) >> threadDelay 1500000
        let handle sent = pGet a1 >>= \case
              ("", c, AEvt SAEConn (Msg' mId _ _)) | c == d2 -> threadDelay 1300000 >> runRight_ (ackMessage a1 d2 mId Nothing) >> pure sent
              ("", c, AEvt SAEConn (A.SENT _ _)) | c == bId -> pure (sent + 1)
              _ -> pure sent
            until_ n sent = when (sent < n) $ handle sent >>= until_ n
        -- the stream runs: the messages of the other device come, one is unacknowledged most of the time
        _ <- timeout 4000000 $ until_ (1 :: Int) 0
        runRight_ $ forM_ ([1 .. 4] :: [Int]) $ \i -> void $ A.sendMessage a1 bId PQEncOn SMP.noMsgFlags ("to the peer " <> bshow i)
        r <- timeout 12000000 $ until_ 4 0
        cancel sender
        r `shouldBe` Just ()
        forM_ ([1 .. 4] :: [Int]) $ \i -> get b >>= \case
          ("", c, Msg' mId _ body) | c == aId -> (body `shouldBe` ("to the peer " <> bshow i)) >> runRight_ (ackMessage b aId mId Nothing)
          t -> expectationFailure $ "unexpected event " <> show t
  where
    aCfg = agentCfg {leaseFence = FenceConfig {fenceInterval = 2, fenceGrace = 0.5}}

-- | The connection of the holder to the router of a device connection stops answering without being closed (a
-- phone that changes its network, a laptop after sleep): the fence cannot confirm the session. The holder must
-- connect again at once, and send; it waited for the client to give the connection up, which takes 15 minutes
-- or more (Kacper's phone, 2026-12-22, Vikunja #219: "refused:send fence (not confirmed)" until the app started again).
testFenceDeadSession :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testFenceDeadSession ps@(t, ASType qsType _) =
  withSmpServer ps . withSmpServerConfigOn t (cfgS2QS qsType) testPort2 $ \_ ->
    withFreezingProxy proxyPort testPort $ \freeze ->
      withAgent 1 aCfg initAgentServers {smp = userServers [proxySrv]} testDB $ \a1 ->
        withAgent 2 agentCfg initAgentServers {smp = userServers [testSMPServer2]} testDB2 $ \b ->
          withAgent 3 aCfg initAgentServers testDB3 $ \a2 -> do
            (aId, bId) <- runRight $ do
              -- the queue of the first device for the second one is reached via the proxy
              (d1, d2) <- makeConnection a1 a2
              confirmDevices a1 d2 a2 d1
              liftIO $ setProtocolServers a1 1 [noAuthSrvCfg testSMPServer2]
              (aId, bId) <- makeConnection a1 b
              exchangeGreetings a1 bId b aId
              pure (aId, bId)
            freeze
            -- the last confirmation expires
            threadDelay 2500000
            mId <- runRight $ fst <$> A.sendMessage a1 bId PQEncOn SMP.noMsgFlags "after the network changed"
            let untilSent = pGet a1 >>= \case
                  ("", c, AEvt SAEConn (A.SENT m _)) | c == bId && m == mId -> pure ()
                  _ -> untilSent
            timeout 25000000 untilSent >>= (`shouldBe` Just ())
            let untilMsg = get b >>= \case
                  ("", c, Msg' _ _ "after the network changed") | c == aId -> pure ()
                  _ -> untilMsg
            timeout 5000000 untilMsg >>= (`shouldBe` Just ())
  where
    aCfg = agentCfg {leaseFence = FenceConfig {fenceInterval = 2, fenceGrace = 0.5}}
    proxyPort = testServerPort 7
    proxySrv = SMPServer testHost proxyPort testKeyHash

-- | E9vf3 (E9v finding 3; E8, R-FENCE: Δ ≥ Δ_s(1+ρ) + δ + γ): the SMP client writes a SEND on a leased connection only
-- within δ (fenceSendDeadline) of the fence check that allowed it. A SEND that the send thread holds longer (here the
-- test knob stalls it for 3 s, as a suspend or a stalled thread) is dropped, not written; the delivery checks the fence
-- again and sends it once. An undelayed SEND is not affected. Before, nothing bounded the time from the check to the
-- write: a holder suspended after its check could write after a forcer's Δ.
testSendDeadlineLate :: HasTestEnv => IO ()
testSendDeadlineLate =
  withAgent 1 aCfg lateServers testDB $ \a1 ->
    withAgent 2 agentCfg initAgentServers testDB2 $ \b ->
      withAgent 3 aCfg initAgentServers testDB3 $ \a2 -> do
        (aId, bId) <- runRight $ do
          (aId, bId) <- makeConnection a1 b
          -- before the connection is leased: its first leased SEND is check 1
          exchangeGreetings a1 bId b aId
          (d1, d2) <- makeConnection a1 a2
          confirmDevices a1 d2 a2 d1
          pure (aId, bId)
        let lateCount = readTVarIO (leaseSendsLate a1)
            sendTo body = runRight $ fst <$> A.sendMessage a1 bId PQEncOn SMP.noMsgFlags body
            untilSent mId = pGet a1 >>= \case
              ("", c, AEvt SAEConn (A.SENT m _)) | c == bId && m == mId -> pure ()
              _ -> untilSent mId
            peerGets label body = timeout 15000000 (get b) >>= \case
              Just ("", c, Msg' mId _ body') | c == aId && body' == body -> runRight_ $ ackMessage b aId mId Nothing
              r -> expectationFailure $ label <> ": expected " <> show body <> " at the peer, got " <> show r
        -- check 1: an undelayed SEND on the leased connection is sent at once and is not counted as late
        m1 <- sendTo "on time"
        timeout 10000000 (untilSent m1) >>= checkIs "check 1: sent" (Just ())
        peerGets "check 1" "on time"
        lateCount >>= checkIs "check 1: not late" 0
        -- the send thread holds the next SEND of this connection for 3 s after its fence check, more than δ
        atomically $ writeTVar (leaseTestSendDelay a1) (Just (bId, 3000000))
        m2 <- sendTo "late"
        -- check 2: the SEND is sent after the fence is checked again
        timeout 20000000 (untilSent m2) >>= checkIs "check 2: sent after the retry" (Just ())
        peerGets "check 2" "late"
        -- check 3: the send thread dropped the late SEND once (it was not written: the peer got it once)
        lateCount >>= checkIs "check 3: dropped once as late" 1
        noMessages b "check 3: the late SEND reached the peer twice"
        -- check 4: the knob was used by the fence check of that SEND
        readTVarIO (leaseTestSendDelay a1) >>= checkIs "check 4: the knob was used" Nothing
        -- check 5: the next SEND is not affected
        m3 <- sendTo "after"
        timeout 10000000 (untilSent m3) >>= checkIs "check 5: sent" (Just ())
        peerGets "check 5" "after"
        lateCount >>= checkIs "check 5: not late" 1
  where
    aCfg = agentCfg {leaseFence = FenceConfig {fenceInterval = 2, fenceGrace = 0.5}, messageRetryInterval = fastMessageRetryInterval}

-- | E9vf3: as testSendDeadlineLate, but the fence closes while the send thread holds the SEND (the router of the device
-- connection goes down, as for a holder that cannot know that the other device did not take the connection, see
-- testLeaseFence). The late SEND is dropped, and it is not sent while the fence is closed; it is sent when the router
-- is back and the holder confirmed the device connection. Before, the SEND that passed its check was written whenever
-- the send thread got to it.
testSendDeadlineFenceClosed :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testSendDeadlineFenceClosed ps@(t, ASType qsType _) =
  withSmpServerConfigOn t (cfgS2QS qsType) testPort2 $ \_ ->
    withAgent 1 aCfg lateServers testDB $ \a1 ->
      withAgent 2 agentCfg initAgentServers {smp = userServers [testSMPServer2]} testDB2 $ \b ->
        withAgent 3 aCfg initAgentServers testDB3 $ \a2 -> do
          (aId, bId, d2, mId) <- withSmpServerStoreLogOn ps testPort $ \_ -> runRight $ do
            (d1, d2) <- makeConnection a1 a2
            confirmDevices a1 d2 a2 d1
            liftIO $ setProtocolServers a1 1 [noAuthSrvCfg testSMPServer2]
            (aId, bId) <- makeConnection a1 b
            exchangeGreetings a1 bId b aId
            -- the send thread holds the next SEND of this connection for 3 s after its fence check
            liftIO $ atomically $ writeTVar (leaseTestSendDelay a1) (Just (bId, 3000000))
            (mId, _) <- A.sendMessage a1 bId PQEncOn SMP.noMsgFlags "late"
            -- check 1: the fence was checked for the SEND (the knob is used there); the router of the device
            -- connection goes down while the send thread holds it
            let untilUsed = readTVarIO (leaseTestSendDelay a1) >>= \case
                  Nothing -> pure ()
                  Just _ -> threadDelay 20000 >> untilUsed
            liftIO $ timeout 5000000 untilUsed >>= checkIs "check 1: the fence was checked" (Just ())
            pure (aId, bId, d2, mId)
          -- check 2: the late SEND is not written (no SENT before the router of the device connection is down), and
          -- not sent again while the fence is closed
          let untilDown sent = pGet a1 >>= \case
                ("", "", AEvt SAENone (DOWN _ cs)) | cs == [d2] -> pure sent
                ("", c, AEvt SAEConn (A.SENT m _)) | c == bId && m == mId -> untilDown True
                _ -> untilDown sent
          timeout 10000000 (untilDown False) >>= checkIs "check 2: the late SEND was sent before the fence closed" (Just False)
          timeout 5000000 (get b) >>= mapM_ (\r -> expectationFailure $ "check 2: the late SEND reached the peer: " <> show r)
          -- check 3: the send thread dropped it as late
          readTVarIO (leaseSendsLate a1) >>= checkIs "check 3: dropped once as late" 1
          -- check 4: the router is back: the holder confirms the device connection, then sends it once
          withSmpServerStoreLogOn ps testPort $ \_ -> do
            let untilSent = pGet a1 >>= \case
                  ("", c, AEvt SAEConn (A.SENT m _)) | c == bId && m == mId -> pure ()
                  _ -> untilSent
            timeout 25000000 untilSent >>= checkIs "check 4: sent when the fence is open" (Just ())
            timeout 10000000 (get b) >>= \case
              Just ("", c, Msg' _ _ "late") | c == aId -> pure ()
              r -> expectationFailure $ "check 4: expected the message at the peer, got " <> show r
            noMessages b "check 4: the late SEND reached the peer twice"
  where
    aCfg = agentCfg {leaseFence = FenceConfig {fenceInterval = 2, fenceGrace = 0.5}, messageRetryInterval = fastMessageRetryInterval}

-- | E9vf3, R-SEND-ABORT (E8 followups §15.3): a SEND on a leased connection that was written and not answered within δ
-- of its fence check ends the session to that router, as a network failure does; the connection is marked dirty
-- (R-REPORT: the router may have it), and the SEND goes again on a new session after the fence is checked again. Here
-- the router of the peer's queue is reached via a proxy that stops passing the bytes of the sessions made until then
-- (the bytes are dropped there, so the peer cannot get the first copy). Before, the SEND was tried again on the same
-- session until the monitor dropped it (3 timeouts and 15 minutes), and its bytes could reach the router any time.
testSendDeadlineAbort :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testSendDeadlineAbort ps@(t, ASType qsType _) =
  withSmpServer ps . withSmpServerConfigOn t (cfgS2QS qsType) testPort2 $ \_ ->
    withFreezingProxyEnds proxyPort testPort2 $ \freeze ends ->
      withAgent 1 aCfg initAgentServers testDB $ \a1 ->
        withAgent 2 agentCfg initAgentServers {smp = userServers [proxySrv]} testDB2 $ \b ->
          withAgent 3 aCfg initAgentServers testDB3 $ \a2 -> do
            (aId, bId) <- runRight $ do
              (d1, d2) <- makeConnection a1 a2
              confirmDevices a1 d2 a2 d1
              -- the queue of the peer is reached via the proxy; the connection to the other device is not
              (aId, bId) <- makeConnection a1 b
              exchangeGreetings a1 bId b aId
              pure (aId, bId)
            freeze
            mId <- runRight $ fst <$> A.sendMessage a1 bId PQEncOn SMP.noMsgFlags "unanswered"
            -- check 1: the session to the peer's router ends (DISCONNECT) within seconds, and the SEND is sent on a new one
            let untilSent down =
                  atomically (readTBQueue $ subQ a1) >>= \case
                    (_, _, AEvt SAENone (DISCONNECT _ _)) -> untilSent True
                    (_, c, AEvt SAEConn (A.SENT m _)) | c == bId && m == mId -> pure down
                    _ -> untilSent down
            timeout 20000000 (untilSent False) >>= checkIs "check 1: the session was aborted and the SEND sent on a new one" (Just True)
            -- check 2: the connection is dirty (R-REPORT), and the SEND was not dropped as late (it was written)
            readTVarIO (leaseSendsDirty a1) >>= checkIs "check 2: dirty" (S.singleton bId)
            readTVarIO (leaseSendsLate a1) >>= checkIs "check 2: not dropped as late" 0
            -- check 4 (E9vf3c): the aborted session's TCP connection ended with an RST (SO_LINGER 0), not with a FIN after
            -- the TLS close: the bytes the kernel had not sent are discarded
            let untilEnds cond = timeout 5000000 $ atomically $ readTVar ends >>= \es -> unless (cond es) retrySTM
            untilEnds (True `elem`) >>= checkIs "check 4: the aborted session was reset" (Just ())
            -- check 3: the peer gets it once, when its own frozen session is made again
            reconnectAllServers b
            let peerMsgs :: Int -> [MsgBody] -> IO [MsgBody]
                peerMsgs n acc =
                  timeout (if null acc then 15000000 else 3000000) (pGet b) >>= \case
                    Just (_, c, AEvt SAEConn (Msg' rId _ body)) | c == aId -> runRight_ (ackMessage b aId rId Nothing) >> peerMsgs n (body : acc)
                    Just _ | n > 0 -> peerMsgs (n - 1) acc
                    _ -> pure $ reverse acc
            peerMsgs 20 [] >>= checkIs "check 3: the peer got the SEND once" ["unanswered"]
            -- check 5 (E9vf3c): the peer's frozen session, which carried no leased SEND, ended with a FIN as before, and
            -- only the aborted session was reset
            untilEnds (False `elem`) >>= checkIs "check 5: the peer's session was closed normally" (Just ())
            (length . filter id <$> readTVarIO ends) >>= checkIs "check 5: one session was reset" 1
  where
    aCfg = agentCfg {leaseFence = FenceConfig {fenceInterval = 2, fenceGrace = 0.5}, messageRetryInterval = fastMessageRetryInterval}
    proxyPort = testServerPort 7
    proxySrv = SMPServer testHost proxyPort testKeyHash

-- | The servers of the agent whose send thread the knob holds for 3 s (leaseTestSendDelay): its response timeout is
-- longer than that, so the send thread answers the late SEND (the test agents' timeout is 2 s, and a SEND whose
-- answer timed out before the send thread got to it was not counted as late).
lateServers :: HasTestEnv => InitialAgentServers
lateServers = initAgentServers {netCfg = (netCfg initAgentServers) {tcpTimeout = NetworkTimeout 6000000 6000000}}

-- | E9vf3b, R-REPORT (E8, task 322 comments 942 and 944): the cases of the report. In all of them C had the connection
-- once, A holds it and sends to the peer (dirty: its session to the peer's router is aborted, R-SEND-ABORT), and C takes
-- it by force. RCDirty: A runs and reads the notice within C's wait, the main case: C keeps the report and acts on it
-- once the takeover's keys are agreed. RCClean: the same with a SEND that the router answered at once. RCRelayed: as
-- RCDirty, but B relays C's notice to A before C's own notice comes (C has no network then). RCDirtyRestart: A is
-- stopped before the takeover and reads the notice when it starts again, after C holds. RCDirtyGaveAway: as
-- RCDirtyRestart, and A gave the connection to B after the dirty SEND.
data ReportCase = RCDirty | RCClean | RCRelayed | RCDirtyRestart | RCDirtyGaveAway
  deriving (Eq, Show)

-- | E9vf3b, R-REPORT: a device whose SEND may reach the router late is dirty, and the mark is stored. When it reads the
-- notice of a forced takeover, it sends LMReport to all its devices; the forcer keeps it (also during its wait, before it
-- holds) and agrees the keys with the peer once more after the takeover's keys are agreed. The conversation goes on
-- without decryption errors. A clean device sends nothing. Before (a1ee985e), a report that came during the wait was
-- dropped, and a report sent to the device of a relayed notice was lost.
testLeaseReport :: (HasCallStack, HasTestEnv) => ReportCase -> (ASrvTransport, AStoreType) -> IO ()
testLeaseReport rc ps@(t, ASType qsType _) =
  withSmpServer ps . withSmpServerConfigOn t (cfgS2QS qsType) testPort2 $ \_ ->
    withFreezingProxy proxyPort testPort2 $ \freeze ->
      withAgent 2 agentCfg initAgentServers {smp = userServers [proxySrv]} testDB2 $ \b ->
        withAgent 3 aCfg initAgentServers testDB3 $ \a2 ->
          withAgent 4 aCfg {userOfflineDelay = 0} initAgentServers (testPath db4) $ \a3 -> do
            threads <- newTVarIO []
            let rpWatch c = do
                  q <- newTQueueIO
                  h <- newTVarIO ([] :: [ATransmission])
                  tid <- forkIO $ forever $ pGet c >>= \e -> atomically (writeTQueue q e >> modifyTVar' h (e :))
                  atomically $ modifyTVar' threads (tid :)
                  pure (q, h)
            (`finally` (readTVarIO threads >>= mapM_ killThread)) $ do
              -- phase 1: A (the first agent) has the connection to the peer; C had it once; A sends
              (aId, bId, d31, evB@(qB, _), (q2, _), ev3@(q3, _)) <- withAgent 1 aCfg initAgentServers testDB $ \a1 -> do
                (aId, bId, d21, d31) <- runRight $ do
                  (aId, bId) <- makeConnection a1 b
                  (d21, d12) <- makeConnection a1 a2
                  (d31, d13) <- makeConnection a1 a3
                  confirmDevices a1 d12 a2 d21
                  confirmDevices a1 d13 a3 d31
                  (d32, d23) <- makeConnection a2 a3
                  confirmDevices a2 d23 a3 d32
                  exchangeGreetings a1 bId b aId
                  pure (aId, bId, d21, d31)
                -- the events of every agent are read all the time: a queue of events holds 4
                evB@(qB, _) <- rpWatch b
                ev2@(q2, _) <- rpWatch a2
                ev3@(q3, _) <- rpWatch a3
                (q1, _) <- rpWatch a1
                -- check 1: C has the connection once and gives it back
                rpGive "check 1, to C" q1 (a3, q3) bId (b, qB) aId
                rpGive "check 1, back to A" q3 (a1, q1) bId (b, qB) aId
                when (rc /= RCClean) $ do
                  freeze
                  -- the sessions of C to the proxy were made before: C does not send to the peer through them
                  reconnectAllServers a3
                -- check 2: A sends; with the freeze its session to the peer's router is aborted (R-SEND-ABORT), and the
                -- SEND goes on a new one. The connection is dirty, and the mark is stored
                (mId, _) <- runRight $ A.sendMessage a1 bId PQEncOn SMP.noMsgFlags "from A"
                rpWait "check 2: A sent" q1 $ rpSentP bId mId
                when (rc /= RCClean) $ reconnectAllServers b
                rpPeerGets "check 2" (b, qB) aId "from A"
                rpDirty a1 bId >>= checkIs "check 2: the mark of A is stored" (rc /= RCClean)
                when (rc == RCDirtyGaveAway) $ do
                  -- check 3: A gives the connection to B, which sends; the mark of A stays
                  rpGive "check 3, to B" q1 (a2, q2) bId (b, qB) aId
                  rpDirty a1 bId >>= checkIs "check 3: the mark stays when the connection is given away" True
                unless restarts $ do
                  -- phase 2, A runs: C takes the connection by force (with no network for RCRelayed: its notices wait)
                  when (rc == RCRelayed) $ setUserNetworkInfo a3 $ UserNetworkInfo UNNone False
                  True <- runRight $ takeConnectionForced a3 1 bId
                  ConnLease {fe = forced} <- rpLease a3 bId
                  if rc == RCRelayed
                    then do
                      -- check 4: B relays C's notice to A (as deviceLeaseState does after the keys of their connection
                      -- were agreed again) before C's own notice comes: A stops, reports to all its devices, and its
                      -- mark is cleared; then C gets its network back
                      _ <- runRight $ A.sendMessage a2 d21 PQEncOn SMP.noMsgFlags $ smpEncode $ DMLease $ LMForced bId forced
                      rpWait "check 4: A stops at the relayed notice" q1 $ leaseEvt bId False
                      rpUntil "check 4: the mark of A is cleared" 10000000 $ not <$> rpDirty a1 bId
                      setUserNetworkInfo a3 $ UserNetworkInfo UNOther True
                    else rpWait "check 4: A stops" q1 $ leaseEvt bId False
                  -- check 5: C keeps the report during its wait, before it holds (E8, comment 944)
                  when (rc /= RCClean) $
                    rpUntil "check 5: C kept the report during the wait" 15000000 $ (\(pending, ConnLease {holds}) -> pending && not holds) <$> rpPending a3 bId
                  agreed <- rpTakeover b evB a3 ev3 aId bId
                  rpAfter rc a1 a3 b evB ev3 aId bId agreed
                pure (aId, bId, d31, evB, ev2, ev3)
              when restarts $ do
                -- phase 2: A is stopped; the user forgets it on C, and C takes the connection by force
                runRight_ $ forgetDeviceConnection a3 d31
                True <- runRight $ takeConnectionForced a3 1 bId
                when (rc == RCDirtyGaveAway) $ rpWait "check 4: B stops" q2 $ leaseEvt bId False
                agreed <- rpTakeover b evB a3 ev3 aId bId
                ConnLease {fe = forced} <- rpLease a3 bId
                readTVarIO (leaseReportsResynced a3) >>= checkIs "check 4: no report yet" 0
                -- phase 3: A starts again and reads the notice of the takeover
                withAgent 1 aCfg initAgentServers testDB $ \a1 -> do
                  _ <- rpWatch a1
                  runRight_ $ subscribeAllConnections a1 False Nothing
                  -- check 5: A read the notice (the chain of the takeover is known on A), and does not hold
                  runRight_ $ void $ leaseWhen "check 5: A read the notice" a1 bId $ \ConnLease {fs} -> fs == forced
                  runRight_ $ holdsOn "check 5" bId [(a1, False), (a3, True)]
                  -- No subscription of C again: A must not subscribe the queue before it read the notice (E8, comment
                  -- 944, point 2: outside the model). If it does, C does not get the peer's message in check 8.
                  rpAfter rc a1 a3 b evB ev3 aId bId agreed
  where
    aCfg = agentCfg {leaseFence = FenceConfig {fenceInterval = 2, fenceGrace = 0.5}, messageRetryInterval = fastMessageRetryInterval}
    proxyPort = testServerPort 7
    proxySrv = SMPServer testHost proxyPort testKeyHash
    db4 = "smp-agent4-lease-report-" <> show rc <> ".test.protocol.db"
    restarts = rc `elem` ([RCDirtyRestart, RCDirtyGaveAway] :: [ReportCase])

-- | testLeaseReport: C holds after its wait, and the keys are agreed with the peer; the number of the agreements that
-- the peer saw so far
rpTakeover :: HasCallStack => AgentClient -> (TQueue ATransmission, TVar [ATransmission]) -> AgentClient -> (TQueue ATransmission, TVar [ATransmission]) -> ConnId -> ConnId -> IO Int
rpTakeover _ (qB, hB) _ (q3, _) aId bId = do
  rpWait "check 4: C holds" q3 $ leaseEvt bId True
  rpWait "check 4: the peer agrees the keys with C" qB $ ratchetSyncP' aId RSOk
  rpWait "check 4: C agrees the keys" q3 $ ratchetSyncP' bId RSOk
  rpCount hB $ ratchetSyncP' aId RSOk

-- | testLeaseReport, after A read the notice: the extra agreement (or none for a clean device), and the conversation
rpAfter :: HasCallStack => ReportCase -> AgentClient -> AgentClient -> AgentClient -> (TQueue ATransmission, TVar [ATransmission]) -> (TQueue ATransmission, TVar [ATransmission]) -> ConnId -> ConnId -> Int -> IO ()
rpAfter rc a1 a3 b (qB, hB) (q3, h3) aId bId agreed = do
  if rc == RCClean
    then do
      -- check 6: a clean device sends no report: C keeps none and agrees no keys
      threadDelay 5000000
      readTVarIO (leaseReportsResynced a3) >>= checkIs "check 6: no report of a clean device" 0
      rpCount hB (ratchetSyncP' aId RSOk) >>= checkIs "check 6: the peer agreed no keys again" agreed
      fst <$> rpPending a3 bId >>= checkIs "check 6: no report kept" False
    else do
      -- check 6: C agreed the keys with the peer once more, after the takeover's agreement
      rpUntil "check 6: C agreed the keys once more after the report" 30000000 $ (== 1) <$> readTVarIO (leaseReportsResynced a3)
      rpWait "check 6: the peer agrees the keys with C again" qB $ ratchetSyncP' aId RSOk
      rpWait "check 6: C agrees the keys again" q3 $ ratchetSyncP' bId RSOk
      -- check 7: the extra agreement is in the lease log of C once, the kept report is cleared, the mark of A too
      log3 <- map logEvent <$> withTransaction (store $ agentEnv a3) (`getLeaseLog` bId)
      checkIs "check 7: the lease log of C" 1 (length $ filter (== LLReported) log3)
      fst <$> rpPending a3 bId >>= checkIs "check 7: the kept report is cleared" False
      rpDirty a1 bId >>= checkIs "check 7: the mark of A is cleared" False
      readTVarIO (leaseReportsResynced a3) >>= checkIs "check 7: one extra agreement" 1
  -- check 8: the conversation goes on both ways, without decryption errors
  (m8, _) <- runRight $ A.sendMessage a3 bId PQEncOn SMP.noMsgFlags "from C"
  rpWait "check 8: C sent" q3 $ rpSentP bId m8
  rpPeerGets "check 8" (b, qB) aId "from C"
  (m8', _) <- runRight $ A.sendMessage b aId PQEncOn SMP.noMsgFlags "to C"
  rpWait "check 8: the peer sent" qB $ rpSentP aId m8'
  rpPeerGets "check 8, C (a restarted A may have taken the subscription of the queue)" (a3, q3) bId "to C"
  rpCount hB (rpCryptoErr aId) >>= checkIs "check 8: decryption errors at the peer" 0
  rpCount h3 (rpCryptoErr bId) >>= checkIs "check 8: decryption errors at C" 0

rpCryptoErr :: ConnId -> ATransmission -> Bool
rpCryptoErr connId = \case
  (_, c, AEvt SAEConn (ERR (AGENT (A_CRYPTO _)))) -> c == connId
  (_, c, AEvt SAEConn (RSYNC rss _ _)) -> c == connId && rss `elem` ([RSRequired, RSAllowed] :: [RatchetSyncState])
  _ -> False

rpLease :: AgentClient -> ConnId -> IO ConnLease
rpLease c connId = withTransaction (store $ agentEnv c) (`getConnLease` connId)

-- the kept report of the connection and its lease (R-REPORT, E9vf3b)
rpPending :: AgentClient -> ConnId -> IO (Bool, ConnLease)
rpPending c connId = withTransaction (store $ agentEnv c) $ \db -> (,) <$> getConnReportPending db connId <*> getConnLease db connId

-- the store's mark of the connection (R-REPORT, E9vf3b)
rpDirty :: AgentClient -> ConnId -> IO Bool
rpDirty c connId = withTransaction (store $ agentEnv c) (`getConnSendDirty` connId)

-- the next event in the queue that matches, within 30 seconds; the others are skipped
rpWait :: HasCallStack => String -> TQueue ATransmission -> (ATransmission -> Bool) -> IO ()
rpWait check q p = timeout 30000000 loop >>= maybe (expectationFailure $ check <> ": no matching event in 30 seconds") pure
  where
    loop = atomically (readTQueue q) >>= \e -> unless (p e) loop

-- the number of the events that match, of all the events of the agent so far
rpCount :: TVar [ATransmission] -> (ATransmission -> Bool) -> IO Int
rpCount h p = length . filter p <$> readTVarIO h

-- waits until the condition holds, checked every 100 ms, for at most this long (microseconds)
rpUntil :: HasCallStack => String -> Int -> IO Bool -> IO ()
rpUntil check t cond = timeout t loop >>= maybe (expectationFailure $ check <> ": not in time") pure
  where
    loop = cond >>= \ok -> unless ok $ threadDelay 100000 >> loop

rpSentP :: ConnId -> AgentMsgId -> ATransmission -> Bool
rpSentP connId mId = \case
  ("", c, AEvt SAEConn (A.SENT m _)) -> c == connId && m == mId
  _ -> False

-- the agent gets the message from its queue of events, and acknowledges it
rpPeerGets :: HasCallStack => String -> (AgentClient, TQueue ATransmission) -> ConnId -> MsgBody -> IO ()
rpPeerGets check (c, q) connId body = timeout 30000000 loop >>= maybe (expectationFailure $ check <> ": no message " <> show body <> " in 30 seconds") pure
  where
    loop =
      atomically (readTQueue q) >>= \case
        ("", cId, AEvt SAEConn (Msg' mId _ body')) | cId == connId && body' == body -> runRight_ $ ackMessage c connId mId Nothing
        _ -> loop

-- the device asks for the connection, the device that has it (its events are fromQ) gives it, and the device that
-- asked sends with it to the peer, which reads it
rpGive :: HasCallStack => String -> TQueue ATransmission -> (AgentClient, TQueue ATransmission) -> ConnId -> (AgentClient, TQueue ATransmission) -> ConnId -> IO ()
rpGive check fromQ (to, toQ) connId peer peerConnId = do
  runRight_ $ requestConnection to 1 connId
  rpWait (check <> ", given") fromQ $ leaseEvt connId False
  rpWait (check <> ", got") toQ $ leaseEvt connId True
  let body = B.pack check
  (mId, _) <- runRight $ A.sendMessage to connId PQEncOn SMP.noMsgFlags body
  rpWait (check <> ", sent") toQ $ rpSentP connId mId
  rpPeerGets check peer peerConnId body

-- | E9vf3b, R-REPORT (E8, task 322, (b)): the router answered a SEND on a leased connection later than δ after its fence
-- check (here the test knob holds the answer for 3 s in the delivery, as an answer that came late through a proxy or
-- SOCKS, where nothing aborts the session): the connection is dirty, and the mark is stored. An answer within δ does
-- not mark it. Before, only a try that failed marked it.
testSendDirtyLateAnswer :: HasTestEnv => IO ()
testSendDirtyLateAnswer =
  withAgent 1 aCfg initAgentServers testDB $ \a1 ->
    withAgent 2 agentCfg initAgentServers testDB2 $ \b ->
      withAgent 3 aCfg initAgentServers testDB3 $ \a2 -> do
        (aId, bId) <- runRight $ do
          (aId, bId) <- makeConnection a1 b
          (d1, d2) <- makeConnection a1 a2
          confirmDevices a1 d2 a2 d1
          exchangeGreetings a1 bId b aId
          pure (aId, bId)
        let sendTo body = runRight $ fst <$> A.sendMessage a1 bId PQEncOn SMP.noMsgFlags body
            untilSent mId = pGet a1 >>= \e -> unless (rpSentP bId mId e) (untilSent mId)
            peerGets label body = timeout 15000000 (get b) >>= \case
              Just ("", c, Msg' mId _ body') | c == aId && body' == body -> runRight_ $ ackMessage b aId mId Nothing
              r -> expectationFailure $ label <> ": expected " <> show body <> " at the peer, got " <> show r
        -- check 1: an answer within δ does not make the connection dirty
        m1 <- sendTo "on time"
        timeout 10000000 (untilSent m1) >>= checkIs "check 1: sent" (Just ())
        peerGets "check 1" "on time"
        rpDirty a1 bId >>= checkIs "check 1: not dirty" False
        -- the delivery holds the next answer of this connection for 3 s, more than δ
        atomically $ writeTVar (leaseTestAnswerDelay a1) (Just (bId, 3000000))
        m2 <- sendTo "answered late"
        timeout 20000000 (untilSent m2) >>= checkIs "check 2: sent" (Just ())
        peerGets "check 2" "answered late"
        -- check 2: the connection is dirty, stored; the SEND was not dropped as late (it was written in time)
        rpDirty a1 bId >>= checkIs "check 2: dirty after a late answer" True
        readTVarIO (leaseSendsDirty a1) >>= checkIs "check 2: dirty in this run" (S.singleton bId)
        readTVarIO (leaseSendsLate a1) >>= checkIs "check 2: not dropped as late" 0
        -- check 3: the knob was used
        readTVarIO (leaseTestAnswerDelay a1) >>= checkIs "check 3: the knob was used" Nothing
  where
    aCfg = agentCfg {leaseFence = FenceConfig {fenceInterval = 2, fenceGrace = 0.5}, messageRetryInterval = fastMessageRetryInterval}

-- | E9vf3b, R-REPORT (E8, task 322, (c)): a held leased connection with a SEND waiting in the delivery when the agent
-- stopped is dirty when the agent starts again, before the delivery resumes: a try may have been in flight, and the
-- kernel or a proxy still sends the bytes of a closed socket. Here the peer's router is down, so every try fails before
-- the router could get the SEND (not dirty in the run). Before, the mark was in memory and a restart lost it.
testSendDirtyAtStart :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testSendDirtyAtStart (t, ASType qsType _) =
  withAgent 2 agentCfg initAgentServers {smp = userServers [testSMPServer2]} testDB2 $ \b ->
    withAgent 3 aCfg initAgentServers testDB3 $ \a2 -> do
      (bId, d2) <- withAgent 1 aCfg initAgentServers testDB $ \a1 -> do
        ids@(bId, _) <- withSmpServerConfigOn t (cfgS2QS qsType) testPort2 $ \_ -> runRight $ do
          (d1, d2) <- makeConnection a1 a2
          confirmDevices a1 d2 a2 d1
          liftIO $ setProtocolServers a1 1 [noAuthSrvCfg testSMPServer2]
          (aId, bId) <- makeConnection a1 b
          exchangeGreetings a1 bId b aId
          pure (bId, d2)
        -- the router of the peer is down: the SEND waits in the delivery
        _ <- runRight $ A.sendMessage a1 bId PQEncOn SMP.noMsgFlags "waiting"
        threadDelay 3000000
        -- check 1: the tries failed before a router could get the SEND: not dirty
        rpDirty a1 bId >>= checkIs "check 1: not dirty while the router is down" False
        pure ids
      -- check 2: the agent starts again: the connection with the waiting delivery is dirty before anything is sent;
      -- the connection to the other device is not marked
      withAgent 1 aCfg initAgentServers testDB $ \a1 -> do
        rpDirty a1 bId >>= checkIs "check 2: dirty at the start" True
        rpDirty a1 d2 >>= checkIs "check 2: the device connection is not marked" False
  where
    aCfg = agentCfg {leaseFence = FenceConfig {fenceInterval = 2, fenceGrace = 0.5}, messageRetryInterval = fastMessageRetryInterval}

-- | E9vf3b, R-REPORT (E8, task 322, 3): builds without LMReport ignore it. An unknown tag would not be ignored: the
-- device message would fail to parse, stay unacknowledged and keep the lease fence closed (deviceMsgBody,
-- handleNotifyAck). So LMReport is encoded as a request for a connection with an ID that no connection has (as
-- LMStateEnd is): an older build reads a request for a connection that it does not have, and keeps it only while it
-- wants that connection (never). This build reads it as the report, refuses a request with such an ID, and ignores a
-- report of a connection that it holds outside the chain of a forced takeover; the device connection goes on working.
testLeaseReportIgnored :: HasTestEnv => IO ()
testLeaseReportIgnored = withAgentClients3 $ \a1 b a2 -> do
  (bId, d1, d2) <- runRight $ do
    (aId, bId) <- makeConnection a1 b
    (d1, d2) <- makeConnection a1 a2
    confirmDevices a1 d2 a2 d1
    exchangeGreetings a1 bId b aId
    pure (bId, d1, d2)
  let report = LMReport bId (Epoch 5 "device")
      body = smpEncode $ DMLease report
  -- check 1: the report decodes as itself, and in the grammar of older builds as a request ('L', 'R' and one string)
  -- for an ID that starts with the marker
  checkIs "check 1: decoded" (Right $ DMLease report) (smpDecode body)
  case smpDecode body :: Either String (Char, Char, ByteString) of
    Right ('L', 'R', cId) -> checkIs "check 1: an ID with the marker" True (reportMarker `B.isPrefixOf` cId)
    r -> expectationFailure $ "check 1: not a request in the older grammar: " <> show r
  -- check 2: a request for such an ID is refused
  runExceptT (requestConnection a2 1 $ reportMarker <> "x") >>= \case
    Left (A.CMD PROHIBITED _) -> pure ()
    r -> expectationFailure $ "check 2: a request with the marker was not refused: " <> show r
  -- check 3: the device sends the report of a connection that this device holds outside a forced chain, then a message:
  -- the report is ignored, and the message comes
  _ <- runRight $ A.sendMessage a2 d1 PQEncOn SMP.noMsgFlags body
  _ <- runRight $ sendDeviceMessage a2 d1 SMP.noMsgFlags "after the report"
  let untilMsg = pGet a1 >>= \case
        ("", c, AEvt SAEConn (Msg' mId _ "after the report")) | c == d2 -> runRight_ $ ackMessage a1 d2 mId Nothing
        _ -> untilMsg
  timeout 15000000 untilMsg >>= checkIs "check 3: the message after the report came" (Just ())
  readTVarIO (leaseReportsResynced a1) >>= checkIs "check 3: no extra agreement" 0
  log1 <- map logEvent <$> withTransaction (store $ agentEnv a1) (`getLeaseLog` bId)
  checkIs "check 3: nothing in the lease log" False (LLReported `elem` log1)
  ConnLease {holds} <- withTransaction (store $ agentEnv a1) (`getConnLease` bId)
  checkIs "check 3: still held" True holds

-- | As checkEq, in IO and with the expected value first (for >>=)
checkIs :: (HasCallStack, Eq a, Show a) => String -> a -> a -> Expectation
checkIs check expected actual = (check, actual) `shouldBe` (check, expected)

-- | E9vf3c: the socket options of R-SEND-ABORT, on a TCP connection on localhost. TCP_USER_TIMEOUT is set where the OS
-- has it (Linux, Android; not macOS, iOS, Windows), and abortSocket closes with an RST, so the other end's read fails
-- instead of returning no bytes. The leased session sets them (Client.hs); this test checks what they do.
testAbortSocket :: HasCallStack => IO ()
testAbortSocket = do
  let hints = N.defaultHints {N.addrSocketType = N.Stream}
  addr : _ <- N.getAddrInfo (Just hints) (Just "127.0.0.1") (Just "0")
  bracket (N.openSocket addr) N.close $ \listener -> do
    N.bind listener (N.addrAddress addr)
    N.listen listener 1
    srvAddr <- N.getSocketName listener
    bracket (N.openSocket addr) N.close $ \cl -> do
      N.connect cl srvAddr
      bracket (fst <$> N.accept listener) N.close $ \srv -> do
        -- check 1: the user timeout is set to the value given, where it is supported
        utSet <- setSocketUserTimeout cl 2000
        checkIs "check 1: user timeout supported" (N.isSupportedSocketOption N.UserTimeout) utSet
        when utSet $ N.getSocketOption cl N.UserTimeout >>= checkIs "check 1: user timeout" 2000
        -- check 3: the leased-SEND counter keeps the user timeout while a SEND waits and puts it back to 0 after the last
        when utSet $ do
          let userTimeout = N.getSocketOption cl N.UserTimeout
          _ <- setSocketUserTimeout cl 0
          leased <- newLeasedSends
          leasedSendStart cl leased 2000
          leasedSendStart cl leased 2000
          userTimeout >>= checkIs "check 3: set while two SENDs wait" 2000
          leasedSendEnd cl leased
          userTimeout >>= checkIs "check 3: kept while one SEND waits" 2000
          leasedSendEnd cl leased
          userTimeout >>= checkIs "check 3: reset after the last SEND" 0
          leasedSendEnd cl leased
          leasedSendStart cl leased 2000
          userTimeout >>= checkIs "check 3: set again by the next SEND" 2000
          leasedSendEnd cl leased
          userTimeout >>= checkIs "check 3: reset again" 0
        -- check 2: written bytes arrive; after abortSocket the other end's read fails with a reset, not an end of file
        NB.sendAll cl "before"
        NB.recv srv 16 >>= checkIs "check 2: bytes before the abort" "before"
        abortSocket cl
        r <- timeout 5000000 $ tryIO $ NB.recv srv 16
        checkIs "check 2: the abort sent an RST" (Just True) (either isResourceVanishedError (const False) <$> r)

-- | A TCP proxy that, when told, stops passing the bytes of the connections made until then, in both directions and
-- without closing them. The connections made after that work.
withFreezingProxy :: N.ServiceName -> N.ServiceName -> (IO () -> IO a) -> IO a
withFreezingProxy port target action = withFreezingProxyEnds port target $ \freeze _ -> action freeze

-- | As withFreezingProxy, and it records how each frozen connection of a client ended: True for an RST (the read
-- failed with ECONNRESET), False for a FIN (the read returned no bytes).
withFreezingProxyEnds :: N.ServiceName -> N.ServiceName -> (IO () -> TVar [Bool] -> IO a) -> IO a
withFreezingProxyEnds port target action = do
  ends <- newTVarIO []
  frozen <- newTVarIO (0 :: Int)
  seqNo <- newTVarIO (0 :: Int)
  let hints = N.defaultHints {N.addrSocketType = N.Stream}
  addr : _ <- N.getAddrInfo (Just hints) (Just "localhost") (Just port)
  bracket (N.openSocket addr) N.close $ \sock -> do
    N.setSocketOption sock N.ReuseAddr 1
    N.bind sock (N.addrAddress addr)
    N.listen sock 16
    let pipe n from to = do
          bs <- NB.recv from 16384
          unless (B.null bs) $ do
            stopped <- (n <=) <$> readTVarIO frozen
            unless stopped $ NB.sendAll to bs
            pipe n from to
        serve = forever $ do
          (client, _) <- N.accept sock
          n <- atomically $ stateTVar seqNo $ \i -> (i + 1, i + 1)
          taddr : _ <- N.getAddrInfo (Just hints) (Just "localhost") (Just target)
          server <- N.openSocket taddr
          N.connect server (N.addrAddress taddr)
          let fromClient = do
                r <- tryIO $ pipe n client server
                stopped <- (n <=) <$> readTVarIO frozen
                when stopped $ atomically $ modifyTVar' ends (either isResourceVanishedError (const False) r :)
          void $ forkIO $ void (tryAny $ fromClient `race_` pipe n server client) `finally` (N.close client >> N.close server)
    withAsync serve $ \_ -> action (atomically $ readTVar seqNo >>= writeTVar frozen) ends

-- | A device that left the profile (abandonConnections, on the notice of its removal) accepts no grant: its request was
-- in the queue of the holder, which gives the connection after it left (E8, #199 comment 511: with no connections to the
-- devices it cannot be fenced). The device that gave the connection finds it among the connections given to that device,
-- and takes it by force when it learns that the device left.
-- | The removal is a lease message: the agent of the removed device stops holding all connections of the user when it
-- reads it, before it is acknowledged, whatever its client does (E8, #199 comment 513: a slow client went on writing
-- after the other device took the connections). The client learns what was abandoned (DEV_REMOVED).
testRemovedStopsAtOnce :: HasTestEnv => IO ()
testRemovedStopsAtOnce = withAgentClients3 $ \a1 b a2 -> runRight_ $ do
  (aId, bId) <- makeConnection a1 b
  (d1, d2) <- makeConnection a1 a2
  confirmDevices a1 d2 a2 d1
  exchangeGreetings a1 bId b aId
  sendDeviceRemoved a2 d1
  untilRemoved a1 d2 bId
  Left (CONN NOT_HELD _) <- tryError $ A.sendMessage a1 bId PQEncOn SMP.noMsgFlags "not sent"
  ConnLease {holds} <- liftIO $ withTransaction (store $ agentEnv a1) (`getConnLease` bId)
  liftIO $ holds `shouldBe` False
  -- a device that left accepts no grants
  [] <- abandonConnections a1 1 []
  pure ()
  where
    untilRemoved :: AgentClient -> ConnId -> ConnId -> ExceptT AgentErrorType IO ()
    untilRemoved c d connId = liftIO (timeout 10000000 loop) >>= maybe (liftIO $ expectationFailure "no DEV_REMOVED in 10 seconds") pure
      where
        loop = liftIO (pGet c) >>= \case
          ("", c', AEvt SAEConn (DEV_REMOVED cs)) | c' == d -> liftIO $ cs `shouldBe` [connId]
          _ -> loop

testDeviceMsgAckedEarly :: HasTestEnv => IO ()
testDeviceMsgAckedEarly =
  withAgent 2 agentCfg initAgentServers testDB2 $ \b ->
    withAgent 3 aCfg initAgentServers testDB3 $ \a2 -> do
      a1 <- getSMPAgentClient' 1 aCfg initAgentServers testDB
      (aId, bId, d1, d2) <- runRight $ do
        (aId, bId) <- makeConnection a1 b
        (d1, d2) <- makeConnection a1 a2
        confirmDevices a1 d2 a2 d1
        exchangeGreetings a1 bId b aId
        pure (aId, bId, d1, d2)
      -- the other device writes three messages; the client of this device acknowledges none of them
      runRight_ $ forM_ ([1 .. 3] :: [Int]) $ \i -> void $ sendDeviceMessage a2 d1 SMP.noMsgFlags ("device " <> bshow i)
      got <- timeout 10000000 $ deviceMsgs a1 d2 3
      map snd <$> got `shouldBe` Just ["device 1", "device 2", "device 3"]
      -- the fence does not wait for the client: this device sends
      runRight_ . void $ A.sendMessage a1 bId PQEncOn SMP.noMsgFlags "to the peer"
      sent <- timeout 10000000 $ untilEvt a1 $ \case ("", c, AEvt SAEConn (A.SENT _ _)) -> c == bId; _ -> False
      sent `shouldBe` Just ()
      get b >>= \case
        ("", c, Msg' mId _ "to the peer") | c == aId -> runRight_ $ ackMessage b aId mId Nothing
        t -> expectationFailure $ "unexpected event " <> show t
      -- the agent stops before the client acknowledged them: the router does not have them, the agent gives them again
      threadDelay 1000000
      disposeAgentClient a1
      a1' <- getSMPAgentClient' 1 aCfg initAgentServers testDB
      runRight_ $ subscribeAllConnections a1' False Nothing
      again <- timeout 10000000 $ deviceMsgs a1' d2 3
      map snd <$> again `shouldBe` Just ["device 1", "device 2", "device 3"]
      runRight_ $ forM_ (maybe [] (map fst) again) $ \mId -> ackMessage a1' d2 mId Nothing
      -- acknowledged: not given after the next restart
      disposeAgentClient a1'
      a1'' <- getSMPAgentClient' 1 aCfg initAgentServers testDB
      runRight_ $ subscribeAllConnections a1'' False Nothing
      runRight_ . void $ sendDeviceMessage a2 d1 SMP.noMsgFlags "device 4"
      next <- timeout 10000000 $ deviceMsgs a1'' d2 1
      map snd <$> next `shouldBe` Just ["device 4"]
      disposeAgentClient a1''
  where
    aCfg = agentCfg {leaseFence = FenceConfig {fenceInterval = 2, fenceGrace = 0.5}}
    deviceMsgs :: AgentClient -> ConnId -> Int -> IO [(AgentMsgId, MsgBody)]
    deviceMsgs c d n
      | n <= 0 = pure []
      | otherwise = pGet c >>= \case
          ("", c', AEvt SAEConn (Msg' mId _ body)) | c' == d -> ((mId, body) :) <$> deviceMsgs c d (n - 1)
          _ -> deviceMsgs c d n
    untilEvt :: AgentClient -> (ATransmission -> Bool) -> IO ()
    untilEvt c p = pGet c >>= \t -> unless (p t) (untilEvt c p)

-- | E9q2: a request that reaches a device before the grant that brings the connection to it for the first time.
-- Three devices of one user. The first has the connection and keeps it for a moment (as during a call), so that
-- the order is fixed: the second device asks (the first one tries again for it), then the third device asks. The
-- first device drops that request (it tries for the second device already, and has given the connection away
-- after that), and the second device has no record of the connection yet: it gets one with its first grant. The
-- second device keeps the request, and gives the connection to the third device when it got it and sent. The
-- third device asks once.
-- Seen in the chat test "should do what the user does on any device on all devices: 3 devices" (testDeviceSync 3,
-- run n2-2): the third device's reaction never left.
testRequestBeforeGrant :: HasTestEnv => IO ()
testRequestBeforeGrant =
  withAgentClients3 $ \a1 b a2 ->
    withAgent 4 agentCfg initAgentServers (testPath "smp-agent4.test.protocol.db") $ \a3 -> runRight_ $ do
      (aId, bId) <- makeConnection a1 b
      -- makeConnection gives the id that its second agent uses first
      (d21, d12) <- makeConnection a1 a2
      (d31, d13) <- makeConnection a1 a3
      (d32, d23) <- makeConnection a2 a3
      confirmDevices a1 d12 a2 d21
      confirmDevices a1 d13 a3 d31
      confirmDevices a2 d23 a3 d32
      exchangeGreetings a1 bId b aId
      liftIO $ keepConnection a1 bId True
      requestConnection a2 1 bId
      liftIO $ threadDelay 1000000
      requestConnection a3 1 bId
      liftIO $ threadDelay 1000000
      -- the second device does not have the connection, and it kept the request of the third device
      known2 <- liftIO $ isRight <$> withTransaction (store $ agentEnv a2) (`getConn` bId)
      liftIO $ known2 `shouldBe` False
      kept2 <- readTVarIO (leaseReqs a2)
      liftIO $ map (\(k, (d, _)) -> (k, d)) (M.toList kept2) `shouldBe` [((1, bId), d23)]
      -- the third device had not asked for the connection when the request of the second device came: it kept nothing
      kept3 <- readTVarIO (leaseReqs a3)
      liftIO $ M.keys kept3 `shouldBe` []
      -- the first device gives the connection to the device that asked first
      liftIO $ keepConnection a1 bId False
      getUntil a1 $ \case ("", c, AEvt SAEConn (LEASE False)) -> c == bId; _ -> False
      getUntil a2 $ \case ("", c, AEvt SAEConn (LEASE True)) -> c == bId; _ -> False
      kept2' <- readTVarIO (leaseReqs a2)
      liftIO $ M.keys kept2' `shouldBe` []
      -- the second device sends what it asked the connection for, and gives it to the third device after that
      sendRecv a2 bId b aId "from the second device"
      getUntil a2 $ \case ("", c, AEvt SAEConn (LEASE False)) -> c == bId; _ -> False
      getUntil a3 $ \case ("", c, AEvt SAEConn (LEASE True)) -> c == bId; _ -> False
      sendRecv a3 bId b aId "from the third device"
      sendRecv b aId a3 bId "to the third device"
      -- one grant on each of the two devices, and the third device has the connection
      log1 <- liftIO $ withTransaction (store $ agentEnv a1) (`getLeaseLog` bId)
      log2 <- liftIO $ withTransaction (store $ agentEnv a2) (`getLeaseLog` bId)
      log3 <- liftIO $ withTransaction (store $ agentEnv a3) (`getLeaseLog` bId)
      liftIO $ do
        moves log1 `shouldBe` [LLGranted]
        moves log2 `shouldBe` [LLAccepted, LLGranted]
        moves log3 `shouldBe` [LLAccepted]
  where
    -- without the refusals (the first device kept the connection, the second one had not sent yet)
    moves :: [LeaseLogEntry] -> [LeaseLogEvent]
    moves = filter (`elem` ([LLGranted, LLAccepted, LLRejected, LLForced] :: [LeaseLogEvent])) . map logEvent
    sendRecv from fromConn to toConn body = do
      (mId, _) <- A.sendMessage from fromConn PQEncOn SMP.noMsgFlags body
      getUntil from $ \case ("", c, AEvt SAEConn (A.SENT m _)) -> c == fromConn && m == mId; _ -> False
      rId <- getMsg to toConn body
      ackMessage to toConn rId Nothing
    getMsg :: HasCallStack => AgentClient -> ConnId -> MsgBody -> ExceptT AgentErrorType IO AgentMsgId
    getMsg c connId body = liftIO $ timeout 30000000 loop >>= maybe (expectationFailure "no message in 30 seconds" >> pure 0) pure
      where
        loop =
          pGet c >>= \case
            ("", cId, AEvt SAEConn (Msg' rId _ body')) | cId == connId && body' == body -> pure rId
            _ -> loop
    -- the next event that matches, within 30 seconds; the others are skipped
    getUntil :: HasCallStack => AgentClient -> (ATransmission -> Bool) -> ExceptT AgentErrorType IO ()
    getUntil c p = liftIO $ timeout 30000000 loop >>= maybe (expectationFailure "no matching event in 30 seconds") pure
      where
        loop = pGet c >>= \t -> unless (p t) loop

-- | E9q2: the requests that a device keeps for a connection that it does not have yet and does not answer.
data KeptRequest
  = -- | the device that asked sent another lease message after the request (E8, F13)
    KeptThenLater
  | -- | the request is of the device that the grant comes from
    KeptFromGranter
  | -- | the request is older than 10 seconds when the grant comes
    KeptOld
  deriving (Eq)

-- As testRequestBeforeGrant up to the kept request. Then the second device gets the connection, sends, and keeps
-- the connection: it does not give it to the device whose request it kept.
testKeptRequestNotAnswered :: HasTestEnv => KeptRequest -> IO ()
testKeptRequestNotAnswered kept =
  withAgentClients3 $ \a1 b a2 ->
    withAgent 4 agentCfg initAgentServers (testPath dbName) $ \a3 -> runRight_ $ do
      (aId, bId) <- makeConnection a1 b
      (d21, d12) <- makeConnection a1 a2
      (d31, d13) <- makeConnection a1 a3
      (d32, d23) <- makeConnection a2 a3
      confirmDevices a1 d12 a2 d21
      confirmDevices a1 d13 a3 d31
      confirmDevices a2 d23 a3 d32
      exchangeGreetings a1 bId b aId
      liftIO $ keepConnection a1 bId True
      requestConnection a2 1 bId
      liftIO $ threadDelay 1000000
      -- the request that the second device keeps: of the third device, or of the first one (which has the connection
      -- and does not ask: the request is sent as the agent sends it)
      if kept == KeptFromGranter
        then void $ A.sendMessage a1 d12 PQEncOn SMP.noMsgFlags $ smpEncode $ DMLease $ LMReq bId
        else requestConnection a3 1 bId
      liftIO $ threadDelay 1000000
      keptReqs a2 >>= \r -> liftIO $ r `shouldBe` [((1, bId), if kept == KeptFromGranter then d21 else d23)]
      case kept of
        KeptThenLater -> do
          -- any lease message that is not a request; the confirmation changes nothing else
          void $ A.sendMessage a3 d32 PQEncOn SMP.noMsgFlags $ smpEncode $ DMLease LMConfirmed
          liftIO $ threadDelay 1000000
          keptReqs a2 >>= \r -> liftIO $ r `shouldBe` []
          liftIO $ keepConnection a1 bId False
        -- the grant of the first device is its next lease message: it drops the request
        KeptFromGranter -> liftIO $ keepConnection a1 bId False
        KeptOld -> do
          liftIO $ threadDelay 11500000
          liftIO $ keepConnection a1 bId False
          -- the first device may have stopped trying for the second one after 10 seconds: it asks again (a device
          -- that has the connection by now does not ask)
          requestConnection a2 1 bId
      leaseGetUntil a1 $ \case ("", c, AEvt SAEConn (LEASE False)) -> c == bId; _ -> False
      leaseGetUntil a2 $ \case ("", c, AEvt SAEConn (LEASE True)) -> c == bId; _ -> False
      keptReqs a2 >>= \r -> liftIO $ r `shouldBe` []
      leaseSendRecv a2 bId b aId "from the second device"
      -- a request that is answered is answered within 0.1 seconds after the delivery
      liftIO $ threadDelay 2000000
      ConnLease {holds} <- liftIO $ withTransaction (store $ agentEnv a2) (`getConnLease` bId)
      liftIO $ holds `shouldBe` True
      log2 <- liftIO $ withTransaction (store $ agentEnv a2) (`getLeaseLog` bId)
      liftIO $ leaseMoves log2 `shouldBe` [LLAccepted]
      known3 <- liftIO $ isRight <$> withTransaction (store $ agentEnv a3) (`getConn` bId)
      liftIO $ known3 `shouldBe` False
      leaseSendRecv b aId a2 bId "to the second device"
  where
    dbName = case kept of
      KeptThenLater -> "smp-agent4-kept-later.test.protocol.db"
      KeptFromGranter -> "smp-agent4-kept-granter.test.protocol.db"
      KeptOld -> "smp-agent4-kept-old.test.protocol.db"

-- | E9q2: without a record of the connection its user is not known, so a request is kept for the user of the
-- device connection that it came by. The second device has two users. Its user 1 waits for a connection, and a
-- device of its user 2 asks for the same connection id: the request is kept for user 2, the grant that is accepted
-- for user 1 does not read it, and the device of user 2 does not get the connection of user 1.
testKeptRequestOtherUser :: HasTestEnv => IO ()
testKeptRequestOtherUser =
  withAgentClients3 $ \a1 b a2 ->
    withAgent 4 agentCfg initAgentServers (testPath "smp-agent4-kept-user.test.protocol.db") $ \a3 -> runRight_ $ do
      (aId, bId) <- makeConnection a1 b
      (d21, d12) <- makeConnection a1 a2
      confirmDevices a1 d12 a2 d21
      user2 <- createUser a2 False [noAuthSrvCfg testSMPServer] [noAuthSrvCfg testXFTPServer]
      (d32, d23) <- makeConnectionForUsers a2 user2 a3 1
      confirmDevices a2 d23 a3 d32
      exchangeGreetings a1 bId b aId
      liftIO $ keepConnection a1 bId True
      requestConnection a2 1 bId
      liftIO $ threadDelay 1000000
      void $ A.sendMessage a3 d32 PQEncOn SMP.noMsgFlags $ smpEncode $ DMLease $ LMReq bId
      liftIO $ threadDelay 1000000
      keptReqs a2 >>= \r -> liftIO $ r `shouldBe` [((user2, bId), d23)]
      liftIO $ keepConnection a1 bId False
      leaseGetUntil a1 $ \case ("", c, AEvt SAEConn (LEASE False)) -> c == bId; _ -> False
      leaseGetUntil a2 $ \case ("", c, AEvt SAEConn (LEASE True)) -> c == bId; _ -> False
      -- the grant was accepted for user 1: the request of the device of user 2 was not read
      keptReqs a2 >>= \r -> liftIO $ r `shouldBe` [((user2, bId), d23)]
      leaseSendRecv a2 bId b aId "from the second device"
      liftIO $ threadDelay 2000000
      ConnLease {holds} <- liftIO $ withTransaction (store $ agentEnv a2) (`getConnLease` bId)
      liftIO $ holds `shouldBe` True
      log2 <- liftIO $ withTransaction (store $ agentEnv a2) (`getLeaseLog` bId)
      liftIO $ leaseMoves log2 `shouldBe` [LLAccepted]
      known3 <- liftIO $ isRight <$> withTransaction (store $ agentEnv a3) (`getConn` bId)
      liftIO $ known3 `shouldBe` False
      leaseSendRecv b aId a2 bId "to the second device"

-- | E9q2b: a device that tries to answer a request (retryGrant) stops when the device that asked sends another lease
-- message (E8, F13), here the grant of the connection: it does not give the connection back after it sent. The first
-- device has a record of the connection and does not hold it; the second device holds it, keeps it for the request
-- of the first device, and sends a request as the agent sends it.
testRetryNotAnsweredAfterGrant :: HasTestEnv => IO ()
testRetryNotAnsweredAfterGrant =
  withAgentClients3 $ \a1 b a2 -> runRight_ $ do
    (aId, bId) <- makeConnection a1 b
    (d21, d12) <- makeConnection a1 a2
    confirmDevices a1 d12 a2 d21
    exchangeGreetings a1 bId b aId
    -- the second device gets the connection and uses it; the first one keeps its record of it
    requestConnection a2 1 bId
    leaseGetUntil a1 $ \case ("", c, AEvt SAEConn (LEASE False)) -> c == bId; _ -> False
    leaseGetUntil a2 $ \case ("", c, AEvt SAEConn (LEASE True)) -> c == bId; _ -> False
    leaseSendRecv a2 bId b aId "from the second device"
    liftIO $ keepConnection a2 bId True
    requestConnection a1 1 bId
    liftIO $ threadDelay 1000000
    void $ A.sendMessage a2 d21 PQEncOn SMP.noMsgFlags $ smpEncode $ DMLease $ LMReq bId
    liftIO $ threadDelay 1000000
    -- check 1: the first device does not hold the connection and tries to answer the request of the second one
    leaseRetries a1 >>= \r -> liftIO $ r `shouldBe` [(bId, d12)]
    liftIO $ keepConnection a2 bId False
    leaseGetUntil a2 $ \case ("", c, AEvt SAEConn (LEASE False)) -> c == bId; _ -> False
    leaseGetUntil a1 $ \case ("", c, AEvt SAEConn (LEASE True)) -> c == bId; _ -> False
    -- check 2: the grant of the second device stopped the trying
    leaseRetries a1 >>= \r -> liftIO $ r `shouldBe` []
    leaseSendRecv a1 bId b aId "from the first device"
    -- a request that is answered is answered within 0.1 seconds after the delivery
    liftIO $ threadDelay 2000000
    -- check 3: the first device still holds the connection
    ConnLease {holds} <- liftIO $ withTransaction (store $ agentEnv a1) (`getConnLease` bId)
    liftIO $ holds `shouldBe` True
    -- check 4: one grant each way
    log1 <- liftIO $ withTransaction (store $ agentEnv a1) (`getLeaseLog` bId)
    log2 <- liftIO $ withTransaction (store $ agentEnv a2) (`getLeaseLog` bId)
    liftIO $ do
      leaseMoves log1 `shouldBe` [LLGranted, LLAccepted]
      leaseMoves log2 `shouldBe` [LLAccepted, LLGranted]
    -- check 5: the first device reads the peer
    leaseSendRecv b aId a1 bId "to the first device"

-- | E9q2b: a device that tries to answer a request (retryGrant) while it waits for the connection itself, and gets it,
-- keeps it for itself for 10 seconds when it does not send (grantConnection), and gives it after that. The trying
-- ended 10 seconds after the request, before the keeping ended, and the request was not answered. The first device
-- has a record of the connection and asks for it; the third device asks 1 second later; the second device holds the
-- connection and keeps it for 2 more seconds.
testRetryAfterWanted :: HasTestEnv => IO ()
testRetryAfterWanted =
  withAgentClients3 $ \a1 b a2 ->
    withAgent 4 agentCfg initAgentServers (testPath "smp-agent4-retry-wanted.test.protocol.db") $ \a3 -> runRight_ $ do
      (aId, bId) <- makeConnection a1 b
      (d21, d12) <- makeConnection a1 a2
      (d31, d13) <- makeConnection a1 a3
      (d32, d23) <- makeConnection a2 a3
      confirmDevices a1 d12 a2 d21
      confirmDevices a1 d13 a3 d31
      confirmDevices a2 d23 a3 d32
      exchangeGreetings a1 bId b aId
      requestConnection a2 1 bId
      leaseGetUntil a1 $ \case ("", c, AEvt SAEConn (LEASE False)) -> c == bId; _ -> False
      leaseGetUntil a2 $ \case ("", c, AEvt SAEConn (LEASE True)) -> c == bId; _ -> False
      leaseSendRecv a2 bId b aId "from the second device"
      liftIO $ keepConnection a2 bId True
      requestConnection a1 1 bId
      liftIO $ threadDelay 1000000
      requestConnection a3 1 bId
      liftIO $ threadDelay 2000000
      -- check 1: the first device tries to answer the third one, the second device the first one
      leaseRetries a1 >>= \r -> liftIO $ r `shouldBe` [(bId, d13)]
      leaseRetries a2 >>= \r -> liftIO $ r `shouldBe` [(bId, d21)]
      liftIO $ keepConnection a2 bId False
      leaseGetUntil a2 $ \case ("", c, AEvt SAEConn (LEASE False)) -> c == bId; _ -> False
      leaseGetUntil a1 $ \case ("", c, AEvt SAEConn (LEASE True)) -> c == bId; _ -> False
      gotAt <- liftIO getCurrentTime
      -- check 2: the first device does not send, and gives the connection to the third device
      leaseGetUntil a1 $ \case ("", c, AEvt SAEConn (LEASE False)) -> c == bId; _ -> False
      givenAt <- liftIO getCurrentTime
      -- check 3: not before it stopped keeping it for itself
      liftIO $ (diffUTCTime givenAt gotAt >= 9.5) `shouldBe` True
      -- check 4: the third device has the connection after one request
      leaseGetUntil a3 $ \case ("", c, AEvt SAEConn (LEASE True)) -> c == bId; _ -> False
      leaseSendRecv a3 bId b aId "from the third device"
      leaseSendRecv b aId a3 bId "to the third device"
      -- check 5: the moves of the connection
      log1 <- liftIO $ withTransaction (store $ agentEnv a1) (`getLeaseLog` bId)
      log2 <- liftIO $ withTransaction (store $ agentEnv a2) (`getLeaseLog` bId)
      log3 <- liftIO $ withTransaction (store $ agentEnv a3) (`getLeaseLog` bId)
      liftIO $ do
        leaseMoves log1 `shouldBe` [LLGranted, LLAccepted, LLGranted]
        leaseMoves log2 `shouldBe` [LLAccepted, LLGranted]
        leaseMoves log3 `shouldBe` [LLAccepted]

-- | E9q2b, E8 F26: the trying (retryGrant) stops only on a lease message of the device that asked about the same
-- connection or about the user. The first device keeps the first connection when the second device asks for it;
-- the second device then gives it another connection; the first device still gives the first connection to the
-- second one when it stops keeping it, without another request.
testRetryAfterOtherGrant :: HasTestEnv => IO ()
testRetryAfterOtherGrant =
  withAgentClients3 $ \a1 b a2 -> runRight_ $ do
    (aId, bId) <- makeConnection a1 b
    (aId2, bId2) <- makeConnection a1 b
    (d21, d12) <- makeConnection a1 a2
    confirmDevices a1 d12 a2 d21
    exchangeGreetings a1 bId b aId
    exchangeGreetings a1 bId2 b aId2
    -- the second device has the second connection
    requestConnection a2 1 bId2
    leaseGetUntil a1 $ \case ("", c, AEvt SAEConn (LEASE False)) -> c == bId2; _ -> False
    leaseGetUntil a2 $ \case ("", c, AEvt SAEConn (LEASE True)) -> c == bId2; _ -> False
    leaseSendRecv a2 bId2 b aId2 "from the second device"
    liftIO $ keepConnection a1 bId True
    requestConnection a2 1 bId
    liftIO $ threadDelay 1000000
    -- check 1: the first device keeps the first connection and tries to answer the request
    leaseRetries a1 >>= \r -> liftIO $ r `shouldBe` [(bId, d12)]
    requestConnection a1 1 bId2
    leaseGetUntil a2 $ \case ("", c, AEvt SAEConn (LEASE False)) -> c == bId2; _ -> False
    leaseGetUntil a1 $ \case ("", c, AEvt SAEConn (LEASE True)) -> c == bId2; _ -> False
    -- check 2: the grant of the other connection did not stop the trying
    leaseRetries a1 >>= \r -> liftIO $ r `shouldBe` [(bId, d12)]
    liftIO $ keepConnection a1 bId False
    -- check 3: the second device gets the first connection without asking again
    leaseGetUntil a1 $ \case ("", c, AEvt SAEConn (LEASE False)) -> c == bId; _ -> False
    leaseGetUntil a2 $ \case ("", c, AEvt SAEConn (LEASE True)) -> c == bId; _ -> False
    leaseSendRecv a2 bId b aId "from the second device on the first connection"
    leaseSendRecv a1 bId2 b aId2 "from the first device on the second connection"
    -- check 4: the moves of the two connections
    log1 <- liftIO $ withTransaction (store $ agentEnv a1) (`getLeaseLog` bId)
    log2 <- liftIO $ withTransaction (store $ agentEnv a2) (`getLeaseLog` bId)
    log1' <- liftIO $ withTransaction (store $ agentEnv a1) (`getLeaseLog` bId2)
    log2' <- liftIO $ withTransaction (store $ agentEnv a2) (`getLeaseLog` bId2)
    liftIO $ do
      leaseMoves log1 `shouldBe` [LLGranted]
      leaseMoves log2 `shouldBe` [LLAccepted]
      leaseMoves log1' `shouldBe` [LLGranted, LLAccepted]
      leaseMoves log2' `shouldBe` [LLAccepted, LLGranted]

-- | E9q2b, E8 F26: a kept request (keepLeaseRequest) is dropped only by a lease message of the device that asked
-- about the same connection or about the user. As testRequestBeforeGrant: the second device has no record of the
-- first connection, asks for it and keeps the request of the third device. The third device then gives the second
-- device another connection; the second device still gives the first connection to the third one after it sent.
testKeptRequestAfterOtherGrant :: HasTestEnv => IO ()
testKeptRequestAfterOtherGrant =
  withAgentClients3 $ \a1 b a2 ->
    withAgent 4 agentCfg initAgentServers (testPath "smp-agent4-kept-other-grant.test.protocol.db") $ \a3 -> runRight_ $ do
      (aId, bId) <- makeConnection a1 b
      (aId2, bId2) <- makeConnection a1 b
      (d21, d12) <- makeConnection a1 a2
      (d31, d13) <- makeConnection a1 a3
      (d32, d23) <- makeConnection a2 a3
      confirmDevices a1 d12 a2 d21
      confirmDevices a1 d13 a3 d31
      confirmDevices a2 d23 a3 d32
      exchangeGreetings a1 bId b aId
      exchangeGreetings a1 bId2 b aId2
      -- the third device has the second connection
      requestConnection a3 1 bId2
      leaseGetUntil a1 $ \case ("", c, AEvt SAEConn (LEASE False)) -> c == bId2; _ -> False
      leaseGetUntil a3 $ \case ("", c, AEvt SAEConn (LEASE True)) -> c == bId2; _ -> False
      leaseSendRecv a3 bId2 b aId2 "from the third device"
      liftIO $ keepConnection a1 bId True
      liftIO $ keepConnection a3 bId2 True
      requestConnection a2 1 bId
      requestConnection a2 1 bId2
      liftIO $ threadDelay 1000000
      requestConnection a3 1 bId
      liftIO $ threadDelay 1000000
      -- check 1: the second device has no record of the first connection and keeps the request of the third device
      keptReqs a2 >>= \r -> liftIO $ r `shouldBe` [((1, bId), d23)]
      liftIO $ keepConnection a3 bId2 False
      leaseGetUntil a3 $ \case ("", c, AEvt SAEConn (LEASE False)) -> c == bId2; _ -> False
      leaseGetUntil a2 $ \case ("", c, AEvt SAEConn (LEASE True)) -> c == bId2; _ -> False
      -- check 2: the grant of the other connection did not drop the request
      keptReqs a2 >>= \r -> liftIO $ r `shouldBe` [((1, bId), d23)]
      liftIO $ keepConnection a1 bId False
      leaseGetUntil a1 $ \case ("", c, AEvt SAEConn (LEASE False)) -> c == bId; _ -> False
      leaseGetUntil a2 $ \case ("", c, AEvt SAEConn (LEASE True)) -> c == bId; _ -> False
      leaseSendRecv a2 bId b aId "from the second device"
      -- check 3: the second device gives the first connection to the third one, which asked once
      leaseGetUntil a2 $ \case ("", c, AEvt SAEConn (LEASE False)) -> c == bId; _ -> False
      leaseGetUntil a3 $ \case ("", c, AEvt SAEConn (LEASE True)) -> c == bId; _ -> False
      leaseSendRecv a3 bId b aId "from the third device"
      -- check 4: the moves of the first connection
      log1 <- liftIO $ withTransaction (store $ agentEnv a1) (`getLeaseLog` bId)
      log2 <- liftIO $ withTransaction (store $ agentEnv a2) (`getLeaseLog` bId)
      log3 <- liftIO $ withTransaction (store $ agentEnv a3) (`getLeaseLog` bId)
      liftIO $ do
        leaseMoves log1 `shouldBe` [LLGranted]
        leaseMoves log2 `shouldBe` [LLAccepted, LLGranted]
        leaseMoves log3 `shouldBe` [LLAccepted]

-- | E9q: the requests of a device to another device that is offline fill its queue at the router (128 messages) no
-- more. The first device has four connections and stops. The second device (3 requests at most without a message of
-- the first one here, 16 by default) asks for the first connection three times: one request goes. Then it asks for
-- the other three once each: two go, the request for the fourth connection is deferred. The first device comes back,
-- reads the three requests and gives the three connections; its first grant is a message of it, so the deferred
-- request goes then, and the fourth connection is given without another request of the client.
testRequestsToOfflineDevice :: HasTestEnv => IO ()
testRequestsToOfflineDevice =
  withAgent 2 agentCfg initAgentServers testDB2 $ \b ->
    withAgent 3 cfg2 initAgentServers testDB3 $ \a2 -> do
      (conns, (d21, d12)) <- withAgent 1 cfg1 initAgentServers testDB $ \a1 -> runRight $ do
        (aId1, bId1) <- makeConnection a1 b
        (aId2, bId2) <- makeConnection a1 b
        (aId3, bId3) <- makeConnection a1 b
        (aId4, bId4) <- makeConnection a1 b
        (d21, d12) <- makeConnection a1 a2
        confirmDevices a1 d12 a2 d21
        exchangeGreetings a1 bId1 b aId1
        exchangeGreetings a1 bId2 b aId2
        exchangeGreetings a1 bId3 b aId3
        exchangeGreetings a1 bId4 b aId4
        liftIO $ threadDelay 500000
        pure ((bId1, bId2, bId3, (aId4, bId4)), (d21, d12))
      let (bId1, bId2, bId3, (aId4, bId4)) = conns
          bIds = [bId1, bId2, bId3, bId4] :: [ConnId]
      -- the first device is offline; the events of the second device until now are skipped
      void $ sentTo a2 d21 1000000
      runRight_ $ replicateM_ 3 $ requestConnection a2 1 bId1
      -- check 1: one request for the first connection
      sentTo a2 d21 2000000 `shouldReturn` 1
      runRight_ $ forM_ ([bId2, bId3, bId4] :: [ConnId]) $ requestConnection a2 1
      -- check 2: two more requests, three in all
      sentTo a2 d21 2000000 `shouldReturn` 2
      -- check 3: the requests that went, and the deferred one
      runRight (deviceReqs a2 d21) `shouldReturn` (S.fromList [(bId1, 1), (bId2, 1), (bId3, 1)], S.fromList [bId4])
      deferredAt <- getCurrentTime
      withAgent 1 cfg1 initAgentServers testDB $ \a1 -> do
        -- the events of the first device are read all the time: the queue of the events of a test agent holds 4, and the
        -- delivery waits while it is full (it reports SENT), so the grants would wait behind unread events
        evts1Var <- newTVarIO ([] :: [ATransmission])
        drainer <- async $ forever $ pGet a1 >>= \t -> atomically $ modifyTVar' evts1Var (t :)
        runRight_ $ subscribeAllConnections a1 False Nothing
        startedAt <- getCurrentTime
        putStrLn $ "DIAG e9q offline: the first device started " <> show (diffUTCTime startedAt deferredAt) <> " after the request was deferred"
        let diag = do
              forM_ bIds $ \bId -> do
                log1 <- withTransaction (store $ agentEnv a1) (`getLeaseLog` bId)
                log2 <- withTransaction (store $ agentEnv a2) (`getLeaseLog` bId)
                putStrLn $ "DIAG e9q offline: lease log of " <> show bId <> ": first device " <> show (map logEvent log1) <> ", second device " <> show (map logEvent log2)
              reqs <- runRight $ deviceReqs a2 d21
              putStrLn $ "DIAG e9q offline: requests of the second device " <> show reqs
              -- the fate of the grants: the parts that the second device has (it accepts a grant with all its parts and
              -- deletes them then), the grants that the first device did not send in full, and its deliveries to the
              -- second device that wait
              parts <- withTransaction (store $ agentEnv a2) $ \db ->
                DB.query db "SELECT conn_id, epoch_n, part_no FROM lease_grant_parts WHERE from_conn_id = ? ORDER BY conn_id, part_no" (Only d21) :: IO [(ConnId, Int64, Int64)]
              putStrLn $ "DIAG e9q offline: grant parts on the second device " <> show parts
              grants <- withTransaction (store $ agentEnv a1) $ \db ->
                DB.query_ db "SELECT conn_id, last_msg_id FROM lease_grants" :: IO [(ConnId, Maybe Int64)]
              putStrLn $ "DIAG e9q offline: grants not sent in full on the first device " <> show grants
              waiting <- withTransaction (store $ agentEnv a1) $ \db ->
                DB.query db "SELECT internal_id FROM snd_message_deliveries WHERE conn_id = ?" (Only d12) :: IO [Only Int64]
              putStrLn $ "DIAG e9q offline: deliveries to the second device that wait on the first device " <> show (length waiting)
              -- the events of the first device since it started: the SENT of its messages to the second device, errors
              evts1 <- reverse <$> readTVarIO evts1Var
              putStrLn $ "DIAG e9q offline: SENT to the second device on the first device " <> show (length $ filter (isSentOn d12) evts1)
              forM_ (filter isErrT evts1) $ \t -> putStrLn $ "DIAG e9q offline: first device " <> show t
            got cs stepName = do
              r <- timeout 30000000 $ leasesTrue a2 $ S.fromList cs
              now <- getCurrentTime
              putStrLn $ "DIAG e9q offline: " <> stepName <> " after " <> show (diffUTCTime now startedAt) <> ": " <> maybe "not all" (const "all") r
              when (isNothing r) $ diag >> expectationFailure (stepName <> ": no LEASE True for all of " <> show cs <> " in 30 seconds")
        -- check 4a: the second device gets the three connections that it asked for while the first device was offline
        got [bId1, bId2, bId3] "check 4a"
        -- check 4b: and the fourth one, after the deferred request, without another request of the client
        got [bId4] "check 4b"
        -- check 5: the grants of the first device came after the last request: nothing is recorded for it
        threadDelay 500000
        runRight (deviceReqs a2 d21) `shouldReturn` (S.empty, S.empty)
        -- check 6: one grant of each connection
        forM_ bIds $ \bId -> do
          log1 <- withTransaction (store $ agentEnv a1) (`getLeaseLog` bId)
          leaseMoves log1 `shouldBe` [LLGranted]
        -- check 7: the second device writes to the peer on the fourth connection
        putStrLn "DIAG e9q offline: check 7"
        runRight_ $ leaseSendRecv a2 bId4 b aId4 "from the second device"
        cancel drainer
  where
    cfg1 = agentCfg {leaseFence = FenceConfig {fenceInterval = 2, fenceGrace = 0.5}}
    cfg2 = agentCfg {leaseRequestsUnheard = 3}
    -- a LEASE True of the other connections does not stop the wait; the errors of the agent are shown
    leasesTrue :: AgentClient -> S.Set ConnId -> IO ()
    leasesTrue c cs =
      unless (S.null cs) $
        pGet c >>= \case
          ("", c', AEvt SAEConn (LEASE True)) -> leasesTrue c (S.delete c' cs)
          t@(_, _, AEvt _ e) -> do
            when (isErrEvt e) $ putStrLn $ "DIAG e9q offline: second device " <> show t
            leasesTrue c cs
    isSentOn :: ConnId -> ATransmission -> Bool
    isSentOn d = \case
      ("", c', AEvt SAEConn (A.SENT _ _)) -> c' == d
      _ -> False
    isErrT :: ATransmission -> Bool
    isErrT (_, _, AEvt _ e) = isErrEvt e
    isErrEvt :: AEvent e -> Bool
    isErrEvt = \case
      ERR _ -> True
      MERR _ _ -> True
      MWARN _ _ -> True
      _ -> False

-- | E9q: a request goes again to a device that did not answer it and sent nothing since, 10 seconds after the first
-- one, not earlier. The first device keeps the connection (as during a call) while the second device asks; it tries
-- to give it for 10 seconds (retryGrant) and stops keeping it after that, so only the next request gives it.
testRequestRepeatedToQuietDevice :: HasTestEnv => IO ()
testRequestRepeatedToQuietDevice =
  withAgentClients3 $ \a1 b a2 -> do
    (aId, bId, d21) <- runRight $ do
      (aId, bId) <- makeConnection a1 b
      (d21, d12) <- makeConnection a1 a2
      confirmDevices a1 d12 a2 d21
      exchangeGreetings a1 bId b aId
      pure (aId, bId, d21)
    keepConnection a1 bId True
    void $ sentTo a2 d21 1000000
    t0 <- getCurrentTime
    let atSecond s = do
          now <- getCurrentTime
          threadDelay $ max 0 $ round ((s - realToFrac (diffUTCTime now t0)) * 1000000 :: Double)
    runRight_ $ requestConnection a2 1 bId
    -- check 1: the request goes
    sentTo a2 d21 1000000 `shouldReturn` 1
    atSecond 4
    runRight_ $ requestConnection a2 1 bId
    -- check 2: not again within 10 seconds, while nothing came from the first device
    sentTo a2 d21 1000000 `shouldReturn` 0
    atSecond 11.5
    keepConnection a1 bId False
    threadDelay 1000000
    -- check 3: the first device stopped trying and still holds the connection
    ConnLease {holds} <- withTransaction (store $ agentEnv a1) (`getConnLease` bId)
    holds `shouldBe` True
    runRight_ $ requestConnection a2 1 bId
    -- check 4: the request went again, and the first device gives the connection
    r <- timeout 30000000 $ untilLease a2 bId
    when (isNothing r) $ do
      log1 <- withTransaction (store $ agentEnv a1) (`getLeaseLog` bId)
      putStrLn $ "DIAG e9q quiet: lease log of the first device " <> show (map logEvent log1)
      expectationFailure "check 4: no LEASE True in 30 seconds"
    -- check 5: the second device writes to the peer
    putStrLn "DIAG e9q quiet: check 5"
    runRight_ $ leaseSendRecv a2 bId b aId "from the second device"
  where
    untilLease :: AgentClient -> ConnId -> IO ()
    untilLease c connId =
      pGet c >>= \case
        ("", c', AEvt SAEConn (LEASE True)) | c' == connId -> pure ()
        _ -> untilLease c connId

-- | E9v5: past the limit of the requests to a device that sends nothing (1 here), a request goes as a probe after
-- the probe time (2 seconds here, 15 minutes by default) since the last request, then twice as long after each probe.
-- The first device holds three connections and keeps the first and the third (as during calls): it answers no
-- request for them and sends nothing. The second probe asks for the second connection, which the first device gives.
testRequestProbes :: HasTestEnv => IO ()
testRequestProbes =
  withAgent 1 agentCfg initAgentServers testDB $ \a1 ->
    withAgent 2 agentCfg initAgentServers testDB2 $ \b ->
      withAgent 3 cfg2 initAgentServers testDB3 $ \a2 -> do
        (aId2, bId1, bId2, bId3, d21) <- runRight $ do
          (aId1, bId1) <- makeConnection a1 b
          (aId2, bId2) <- makeConnection a1 b
          (aId3, bId3) <- makeConnection a1 b
          (d21, d12) <- makeConnection a1 a2
          confirmDevices a1 d12 a2 d21
          exchangeGreetings a1 bId1 b aId1
          exchangeGreetings a1 bId2 b aId2
          exchangeGreetings a1 bId3 b aId3
          pure (aId2, bId1, bId2, bId3, d21)
        keepConnection a1 bId1 True
        keepConnection a1 bId3 True
        -- the events of the first device are read all the time (the queue of the events of a test agent holds 4)
        withAsync (forever $ void $ pGet a1) $ \_ -> do
          void $ sentTo a2 d21 1000000
          t0 <- getCurrentTime
          let atSecond s = do
                now <- getCurrentTime
                threadDelay $ max 0 $ round ((s - realToFrac (diffUTCTime now t0)) * 1000000 :: Double)
          runRight_ $ requestConnection a2 1 bId1
          -- check 1: the first request goes
          sentTo a2 d21 500000 `shouldReturn` 1
          runRight_ $ requestConnection a2 1 bId2
          -- check 2: the limit is reached and no probe is due: the request is deferred
          sentTo a2 d21 500000 `shouldReturn` 0
          atSecond 2.5
          runRight_ $ requestConnection a2 1 bId3
          -- check 3: 2 seconds after the last request, a probe goes
          sentTo a2 d21 500000 `shouldReturn` 1
          -- 3 seconds after the probe: a probe time that stays 2 seconds would send now, the doubled one (4 s) does not
          atSecond 5.5
          runRight_ $ requestConnection a2 1 bId2
          -- check 4: the next probe only 4 seconds after that one
          sentTo a2 d21 500000 `shouldReturn` 0
          atSecond 7
          runRight_ $ requestConnection a2 1 bId2
          -- check 5: the second probe goes, and the first device gives the second connection
          r <- timeout 30000000 $ untilLease a2 bId2
          when (isNothing r) $ expectationFailure "check 5: no LEASE True for the second connection in 30 seconds"
          putStrLn "DIAG e9q probes: check 6"
          -- check 6: the second device writes to the peer on it
          runRight_ $ leaseSendRecv a2 bId2 b aId2 "from the second device"
  where
    cfg2 = agentCfg {leaseRequestsUnheard = 1, leaseRequestProbe = 2}
    untilLease :: AgentClient -> ConnId -> IO ()
    untilLease c connId =
      pGet c >>= \case
        ("", c', AEvt SAEConn (LEASE True)) | c' == connId -> pure ()
        _ -> untilLease c connId

-- | E9q3: the requests of a device to another device that sends nothing are stored, so the back-off for each
-- connection, the limit of the requests without a message of the device (2 here) and the doubling of the probe time
-- (6 seconds here) continue after a restart of the agent that asks. A message of the device deletes the stored counts.
-- The first device is offline while the second device asks for its four connections and restarts twice; then it
-- comes back and gives them.
testRequestCountsAfterRestart :: HasTestEnv => IO ()
testRequestCountsAfterRestart =
  withAgent 2 agentCfg initAgentServers testDB2 $ \b -> do
    -- run 1 of the second device: the connections are made, then the first device stops
    (bIds, d21, tB) <- withAgent 3 cfg2 initAgentServers testDB3 $ \a2 -> do
      (bIds, d21) <- withAgent 1 cfg1 initAgentServers testDB $ \a1 -> runRight $ do
        (aId1, bId1) <- makeConnection a1 b
        (aId2, bId2) <- makeConnection a1 b
        (aId3, bId3) <- makeConnection a1 b
        (aId4, bId4) <- makeConnection a1 b
        (d21, d12) <- makeConnection a1 a2
        confirmDevices a1 d12 a2 d21
        exchangeGreetings a1 bId1 b aId1
        exchangeGreetings a1 bId2 b aId2
        exchangeGreetings a1 bId3 b aId3
        exchangeGreetings a1 bId4 b aId4
        liftIO $ threadDelay 500000
        pure ((bId1, bId2, bId3, bId4), d21)
      let (bId1, bId2, bId3, _) = bIds
      void $ sentTo a2 d21 1000000
      runRight_ $ requestConnection a2 1 bId1
      -- check 1: the first request goes
      sentCheck "check 1" a2 d21 1000000 1
      tB <- getCurrentTime
      runRight_ $ requestConnection a2 1 bId2
      -- check 2: the second one goes, the limit is reached
      sentCheck "check 2" a2 d21 1000000 1
      runRight_ $ requestConnection a2 1 bId3
      -- check 3: the third one is deferred
      sentCheck "check 3" a2 d21 500000 0
      pure (bIds, d21, tB)
    let (bId1, bId2, bId3, bId4) = bIds
        atSecond t0 s = do
          now <- getCurrentTime
          threadDelay $ max 0 $ round ((s - realToFrac (diffUTCTime now t0)) * 1000000 :: Double)
    -- run 2: the second device was restarted
    tP <- withAgent 3 cfg2 initAgentServers testDB3 $ \a2 -> do
      runRight_ $ subscribeAllConnections a2 False Nothing
      runRight_ $ requestConnection a2 1 bId1
      -- check 4: the back-off of the first connection continues: no request within 10 seconds of the first one
      sentCheck "check 4" a2 d21 500000 0
      runRight_ $ requestConnection a2 1 bId3
      -- check 5: the limit continues: the third connection is deferred again (no probe is due before 6 seconds)
      sentCheck "check 5" a2 d21 500000 0
      -- check 6: what was loaded, and the deferral of this run
      reqs6 <- runRight $ deviceReqs a2 d21
      labelled "check 6" reqs6 (S.fromList [(bId1, 1), (bId2, 1)], S.fromList [bId3])
      atSecond tB 6.8
      tP <- getCurrentTime
      runRight_ $ requestConnection a2 1 bId3
      -- check 7: 6 seconds after the last request, a probe goes
      sentCheck "check 7" a2 d21 500000 1
      pure tP
    -- run 3: restarted again
    withAgent 3 cfg2 initAgentServers testDB3 $ \a2 -> do
      runRight_ $ subscribeAllConnections a2 False Nothing
      -- 8 seconds after the probe: a probe time that starts at 6 seconds again would send now, the doubled one (12 s)
      -- does not
      atSecond tP 8
      runRight_ $ requestConnection a2 1 bId4
      -- check 8: the probe time doubled over the restart
      sentCheck "check 8" a2 d21 500000 0
      -- check 9: the probe was counted and loaded
      probes9 <- M.lookup d21 <$> readTVarIO (leaseReqsProbes a2)
      labelled "check 9" probes9 (Just 1)
      atSecond tP 12.8
      runRight_ $ requestConnection a2 1 bId4
      -- check 10: the second probe goes 12 seconds after the first one
      sentCheck "check 10" a2 d21 500000 1
      -- the first device comes back and reads the four requests; its events are read all the time (the queue of the
      -- events of a test agent holds 4)
      withAgent 1 cfg1 initAgentServers testDB $ \a1 ->
        withAsync (forever $ void $ pGet a1) $ \_ -> do
          runRight_ $ subscribeAllConnections a1 False Nothing
          -- check 11: the second device gets the four connections
          r <- timeout 60000000 $ leasesTrue a2 $ S.fromList [bId1, bId2, bId3, bId4]
          when (isNothing r) $ expectationFailure "check 11: no LEASE True for all four connections in 60 seconds"
          -- check 12: the messages of the first device deleted the stored counts
          threadDelay 500000
          stored12 <- withTransaction (store $ agentEnv a2) $ \db -> (,) <$> getLeaseRequestsSent db <*> getLeaseRequestProbes db
          labelled "check 12" (filter (\(d, _, _, _) -> d == d21) (fst stored12), filter ((== d21) . fst) (snd stored12)) ([], [])
    -- run 4: nothing is loaded for the first device
    withAgent 3 cfg2 initAgentServers testDB3 $ \a2 -> do
      reqs13 <- runRight $ deviceReqs a2 d21
      probes13 <- M.lookup d21 <$> readTVarIO (leaseReqsProbes a2)
      -- check 13: no requests and no probes are counted after the restart
      labelled "check 13" (reqs13, probes13) ((S.empty, S.empty), Nothing)
  where
    cfg1 = agentCfg {leaseFence = FenceConfig {fenceInterval = 2, fenceGrace = 0.5}}
    cfg2 = agentCfg {leaseRequestsUnheard = 2, leaseRequestProbe = 6}
    sentCheck :: String -> AgentClient -> ConnId -> Int -> Int -> IO ()
    sentCheck check c connId t expected = ((check,) <$> sentTo c connId t) `shouldReturn` (check, expected)
    labelled :: (Eq a, Show a) => String -> a -> a -> IO ()
    labelled check actual expected = (check, actual) `shouldBe` (check, expected)
    leasesTrue :: AgentClient -> S.Set ConnId -> IO ()
    leasesTrue c cs =
      unless (S.null cs) $
        pGet c >>= \case
          ("", c', AEvt SAEConn (LEASE True)) -> leasesTrue c (S.delete c' cs)
          _ -> leasesTrue c cs

-- the number of messages of the connection that the router took (SENT), until no event comes for the time (in
-- microseconds); the other events are skipped
sentTo :: AgentClient -> ConnId -> Int -> IO Int
sentTo c connId t = go 0
  where
    go :: Int -> IO Int
    go n =
      timeout t (pGet c) >>= \case
        Just ("", c', AEvt SAEConn (A.SENT _ _)) | c' == connId -> go (n + 1)
        Just _ -> go n
        Nothing -> pure n

-- the requests of a device to another device since a message of that device came, with their numbers, and the
-- deferred ones, without their times (E9q)
deviceReqs :: AgentClient -> ConnId -> ExceptT AgentErrorType IO (S.Set (ConnId, Int), S.Set ConnId)
deviceReqs c d = do
  sent <- maybe [] (map (\(k, (_, n)) -> (k, n)) . M.toList) . M.lookup d <$> readTVarIO (leaseReqsSent c)
  deferred <- maybe [] M.keys . M.lookup d <$> readTVarIO (leaseReqsDeferred c)
  pure (S.fromList sent, S.fromList deferred)

-- the connections that the device tries to give (retryGrant), with the device connection of the request
leaseRetries :: AgentClient -> ExceptT AgentErrorType IO [(ConnId, ConnId)]
leaseRetries c = map (\(k, (d, _)) -> (k, d)) . M.toList <$> readTVarIO (leaseAsked c)

-- the requests that the device keeps, without their times
keptReqs :: AgentClient -> ExceptT AgentErrorType IO [((UserId, ConnId), ConnId)]
keptReqs c = map (\(k, (d, _)) -> (k, d)) . M.toList <$> readTVarIO (leaseReqs c)

-- the lease log without the refusals
leaseMoves :: [LeaseLogEntry] -> [LeaseLogEvent]
leaseMoves = filter (`elem` ([LLGranted, LLAccepted, LLRejected, LLForced] :: [LeaseLogEvent])) . map logEvent

-- the next event that matches, within 30 seconds; the others are skipped
leaseGetUntil :: HasCallStack => AgentClient -> (ATransmission -> Bool) -> ExceptT AgentErrorType IO ()
leaseGetUntil c p = liftIO $ timeout 30000000 loop >>= maybe (expectationFailure "no matching event in 30 seconds") pure
  where
    loop = pGet c >>= \t -> unless (p t) loop

leaseSendRecv :: HasCallStack => AgentClient -> ConnId -> AgentClient -> ConnId -> MsgBody -> ExceptT AgentErrorType IO ()
leaseSendRecv from fromConn to toConn body = do
  (mId, _) <- A.sendMessage from fromConn PQEncOn SMP.noMsgFlags body
  leaseGetUntil from $ \case ("", c, AEvt SAEConn (A.SENT m _)) -> c == fromConn && m == mId; _ -> False
  rId <- liftIO $ timeout 30000000 received >>= maybe (expectationFailure "no message in 30 seconds" >> pure 0) pure
  ackMessage to toConn rId Nothing
  where
    received =
      pGet to >>= \case
        ("", cId, AEvt SAEConn (Msg' rId _ body')) | cId == toConn && body' == body -> pure rId
        _ -> received

testLeftRefusesGrant :: HasTestEnv => IO ()
testLeftRefusesGrant = withAgentClients3 $ \a1 b a2 -> runRight_ $ do
  (aId, bId) <- makeConnection a1 b
  (d1, d2) <- makeConnection a1 a2
  confirmDevices a1 d2 a2 d1
  exchangeGreetings a1 bId b aId
  -- the second device left (it read its removal); the first device gives it the connection (its request was waiting)
  [] <- abandonConnections a2 1 []
  [bId'] <- releaseConnections a1 d2 [bId]
  liftIO $ bId' `shouldBe` bId
  getL a1 d2 ##> ("", bId, LEASE False)
  -- no END here: the second device does not subscribe the queues
  liftIO $ threadDelay 2000000
  -- the grant was rejected: the snapshot was not imported, the second device does not have the connection
  log2 <- liftIO $ withTransaction (store $ agentEnv a2) (`getLeaseLog` bId)
  liftIO $ map logEvent log2 `shouldBe` [LLRejected]
  Left (CONN NOT_FOUND _) <- tryError $ A.sendMessage a2 bId PQEncOn SMP.noMsgFlags "not sent"
  -- the first device gave it to the device that left: it takes it by force
  granted <- getConnsGrantedTo a1 d2
  liftIO $ granted `shouldBe` [bId]
  -- a device of the profile again accepts grants
  setLeaseUserLeft a2 1 False
  [] <- getConnsGrantedTo a1 d1
  pure ()
  where
    getL c deviceConn =
      get c >>= \case
        ("", cId, A.SENT _ _) | cId == deviceConn -> getL c deviceConn
        r -> pure r

testReclaimGrant :: HasTestEnv => IO ()
testReclaimGrant = withAgentClients3 $ \a1 b a2 -> runRight_ $ do
  (aId, bId) <- makeConnection a1 b
  (d1, d2) <- makeConnection a1 a2
  confirmDevices a1 d2 a2 d1
  exchangeGreetings a1 bId b aId
  -- The second device left: it deleted its queue at the router, so the grant cannot be delivered. A device that
  -- only stopped would not do: the router accepts the grant for it, and a grant that was sent is not taken back.
  deleteConnection a2 d1
  [bId'] <- releaseConnections a1 d2 [bId]
  liftIO $ bId' `shouldBe` bId
  grantNotSent a1 d2 bId
  Left (CONN NOT_HELD _) <- tryError $ A.sendMessage a1 bId PQEncOn SMP.noMsgFlags "not sent"
  -- the first device deletes the connection to the device that left: it has the connection again
  deleteConnection a1 d2
  ConnLease {holds, epoch} <- liftIO $ withTransaction (store $ agentEnv a1) (`getConnLease` bId)
  liftIO $ (holds, epochN epoch) `shouldBe` (True, 2)
  getL bId a1 d2 ##> ("", bId, LEASE True)
  log1 <- liftIO $ withTransaction (store $ agentEnv a1) (`getLeaseLog` bId)
  liftIO $ map logEvent log1 `shouldBe` [LLGranted, LLForced]
  -- with the ratchet of the grant: the peer reads what it sends, and it reads the peer
  sendRecv bId a1 d2 bId b "" aId "after the grant came back"
  sendRecv bId b "" aId a1 d2 bId "to the first device"
  where
    -- the connection is given and the router refused the grant: the two events come from different threads
    grantNotSent :: AgentClient -> ConnId -> ConnId -> ExceptT AgentErrorType IO ()
    grantNotSent c d connId = liftIO (timeout 10000000 $ loop False False) >>= maybe (liftIO $ expectationFailure "the grant was not refused in 10 seconds") pure
      where
        loop True True = pure ()
        loop given refused =
          get c >>= \case
            ("", cId, LEASE False) | cId == connId -> loop True refused
            ("", cId, MERR _ (SMP _ AUTH)) | cId == d -> loop given True
            r -> expectationFailure $ "unexpected event: " <> show r
    -- A grant in more than one part is refused once for each part.
    -- E9vf7b: the subscription after the reclaim runs in a thread of its own, after a full fence check that can run
    -- while the device connection is still being deleted. The window it opens is then not the window of the devices
    -- that are left, the SUB is refused as fence-closed (LEASE True, a temporary error), and the subscription worker
    -- subscribes the connection later: UP for this connection, before or after LEASE True. Any other event fails.
    getL :: ConnId -> AgentClient -> ConnId -> ExceptT AgentErrorType IO (AEntityTransmission 'AEConn)
    getL reclaimed c deviceConn =
      pGet c >>= \case
        ("", cId, AEvt SAEConn (MERR _ (SMP _ AUTH))) | cId == deviceConn -> getL reclaimed c deviceConn
        ("", "", AEvt SAENone (UP _ cs)) | cs == [reclaimed] -> getL reclaimed c deviceConn
        ("", cId, AEvt SAEConn e) -> pure ("", cId, e)
        r -> liftIO (expectationFailure $ "unexpected event: " <> show r) >> getL reclaimed c deviceConn
    sendRecv reclaimed from fromDev fromConn to toDev toConn body = do
      (mId, _) <- A.sendMessage from fromConn PQEncOn SMP.noMsgFlags body
      getL reclaimed from fromDev =##> \case ("", cId, A.SENT mId' _) -> cId == fromConn && mId' == mId; _ -> False
      rId <- getL reclaimed to toDev >>= \case
        ("", cId, Msg' rId _ body') | cId == toConn && body' == body -> pure rId
        r -> liftIO $ expectationFailure ("unexpected event: " <> show r) >> pure 0
      ackMessage to toConn rId Nothing

-- | As testReclaimGrant, but a third device took the connection by force after the grant was made: its notice was
-- read (it is written to the lease here, with an epoch that is not above the epoch of the grant, so only the forced
-- epoch that was seen, fs, says it). The grant is not taken back when the device connection is deleted: the device
-- that took the connection has it.
testReclaimGrantForced :: HasTestEnv => IO ()
testReclaimGrantForced = withAgentClients3 $ \a1 b a2 -> runRight_ $ do
  (aId, bId) <- makeConnection a1 b
  (d1, d2) <- makeConnection a1 a2
  confirmDevices a1 d2 a2 d1
  exchangeGreetings a1 bId b aId
  -- the second device left: the grant cannot be delivered
  deleteConnection a2 d1
  [bId'] <- releaseConnections a1 d2 [bId]
  liftIO $ bId' `shouldBe` bId
  liftIO (timeout 10000000 $ grantNotSent a1 d2 bId False False) >>= maybe (liftIO $ expectationFailure "the grant was not refused in 10 seconds") pure
  -- what the notice of the takeover of another device leaves when its epoch is not above the epoch of the grant
  liftIO $ withTransaction (store $ agentEnv a1) $ \db -> do
    lease@ConnLease {epoch, fe} <- getConnLease db bId
    (epochN epoch, fe) `shouldBe` (1, noEpoch)
    setConnLease db bId (lease {fs = Epoch 1 ""} :: ConnLease)
  deleteConnection a1 d2
  liftIO $ threadDelay 1000000
  ConnLease {holds, epoch = epoch'} <- liftIO $ withTransaction (store $ agentEnv a1) (`getConnLease` bId)
  liftIO $ (holds, epochN epoch') `shouldBe` (False, 1)
  log1 <- liftIO $ withTransaction (store $ agentEnv a1) (`getLeaseLog` bId)
  liftIO $ map logEvent log1 `shouldBe` [LLGranted]
  Left (CONN NOT_HELD _) <- tryError $ A.sendMessage a1 bId PQEncOn SMP.noMsgFlags "not sent"
  pure ()
  where
    -- the connection is given and the router refused the grant: the two events come from different threads
    grantNotSent :: AgentClient -> ConnId -> ConnId -> Bool -> Bool -> IO ()
    grantNotSent _ _ _ True True = pure ()
    grantNotSent c d connId given refused =
      get c >>= \case
        ("", cId, LEASE False) | cId == connId -> grantNotSent c d connId True refused
        ("", cId, MERR _ (SMP _ AUTH)) | cId == d -> grantNotSent c d connId given True
        r -> expectationFailure $ "unexpected event: " <> show r

-- | E9vf7: as testReclaimGrant, but the second device is online. The router took the last part of the grant, and the
-- agent of the first device stopped before it recorded that (leaseTestStopAfterGrant): the grant is still in the
-- store, its last part waits in the queue (LGQueued), and the second device accepted it. When the first device then
-- deletes the connection to the second device, it must not take the connection back: the second device has it, and
-- the ratchet of the grant may be used there. The connection stays with no holder on the first device (the client
-- takes it by force, getConnsGrantedTo).
testReclaimGrantTaken :: HasTestEnv => IO ()
testReclaimGrantTaken = withAgentClients3 $ \a1 b a2 -> runRight_ $ do
  (aId, bId) <- makeConnection a1 b
  (d1, d2) <- makeConnection a1 a2
  confirmDevices a1 d2 a2 d1
  exchangeGreetings a1 bId b aId
  liftIO $ atomically $ writeTVar (leaseTestStopAfterGrant a1) True
  [bId'] <- releaseConnections a1 d2 [bId]
  liftIO $ bId' `shouldBe` bId
  leaseGetUntil a1 $ \case ("", c, AEvt SAEConn (LEASE False)) -> c == bId; _ -> False
  -- check 1: the second device got the grant and holds the connection
  leaseGetUntil a2 $ \case ("", c, AEvt SAEConn (LEASE True)) -> c == bId; _ -> False
  ConnLease {holds = holds2} <- liftIO $ withTransaction (store $ agentEnv a2) (`getConnLease` bId)
  liftIO $ unless holds2 $ expectationFailure "check 1: the second device does not hold the connection"
  -- check 2: the window: the grant is still in the store of the first device, with its last part waiting
  ConnLease {epoch = grantEpoch} <- liftIO $ withTransaction (store $ agentEnv a1) (`getConnLease` bId)
  st <- liftIO $ withTransaction (store $ agentEnv a1) $ \db -> getLeaseGrantState db bId grantEpoch
  liftIO $ case st of
    LGQueued _ -> pure ()
    _ -> expectationFailure $ "check 2: the grant is not waiting in the queue: " <> show st
  deleteConnection a1 d2
  liftIO $ threadDelay 1000000
  -- check 3: the first device did not take the connection back
  ConnLease {holds = holds1, epoch = epoch1} <- liftIO $ withTransaction (store $ agentEnv a1) (`getConnLease` bId)
  liftIO $ when (holds1 || epoch1 /= grantEpoch) $ expectationFailure $ "check 3: the first device took the connection back: " <> show (holds1, epoch1)
  log1 <- liftIO $ withTransaction (store $ agentEnv a1) (`getLeaseLog` bId)
  liftIO $ unless (map logEvent log1 == [LLGranted]) $ expectationFailure $ "check 3: lease log of the first device " <> show (map logEvent log1)
  Left (CONN NOT_HELD _) <- tryError $ A.sendMessage a1 bId PQEncOn SMP.noMsgFlags "not sent"
  -- check 4: the grant is gone from the store
  st' <- liftIO $ withTransaction (store $ agentEnv a1) $ \db -> getLeaseGrantState db bId grantEpoch
  liftIO $ unless (st' == LGGone) $ expectationFailure $ "check 4: the grant is still in the store: " <> show st'
  -- check 5: the second device still holds the connection, and nothing else does
  ConnLease {holds = holds2'} <- liftIO $ withTransaction (store $ agentEnv a2) (`getConnLease` bId)
  liftIO $ unless holds2' $ expectationFailure "check 5: the second device does not hold the connection"

-- | E9vf7b (E8, task 315, R-SUB-HELD): what reclaimGrants does after it took a grant back. As testReclaimGrant (the
-- second device left, so its grant is refused with AUTH), with a third device. The subscription after a reclaim runs in
-- a thread of its own (the deletion does not wait for it), under the lock of the connection and only while this device
-- has it, and tells the client: LEASE True, nothing when the connection was given away first, ERR on an error.
-- - RRSubOnItsWay: the SUB of the first device is held after its fence check (leaseTestSubDelay) while the third
--   device asks for the connection. The grant waits for the lock, so the SUB of the third device comes after it: the
--   router does not end the third device's subscription, and it gets the message of the peer.
-- - RRGivenFirst: the thread waits before it takes the lock (leaseTestHeldDelay) and the third device gets the
--   connection first: the first device does not subscribe and sends no LEASE True.
-- - RRConnDeleted: the connection is deleted while the thread waits: the client gets ERR, not LEASE True.
testReclaimSubscribe :: HasTestEnv => ReclaimRace -> IO ()
testReclaimSubscribe race =
  withAgentClients3 $ \a1 b a2 ->
    withAgent 4 agentCfg initAgentServers (testPath db4) $ \a3 -> do
      (aId, bId, d12) <- runRight $ do
        (aId, bId) <- makeConnection a1 b
        -- makeConnection gives the id that its second agent uses first
        (d21, d12) <- makeConnection a1 a2
        (d31, d13) <- makeConnection a1 a3
        confirmDevices a1 d12 a2 d21
        confirmDevices a1 d13 a3 d31
        exchangeGreetings a1 bId b aId
        -- the second device left: it deleted its queue at the router, so the grant to it is refused
        deleteConnection a2 d21
        pure (aId, bId, d12)
      withEvents a1 $ \ev1 -> withEvents b $ \evb -> withEvents a2 $ \_ -> withEvents a3 $ \ev3 -> runRight_ $ do
        [bId'] <- releaseConnections a1 d12 [bId]
        liftIO $ bId' `shouldBe` bId
        -- check 1: the connection is given and the router refused the grant (two events from different threads)
        waitEvt "check 1: the first device did not give the connection" ev1 $ leaseEvt bId False
        waitEvt "check 1: the router did not refuse the grant" ev1 $ \case ("", c, AEvt SAEConn (MERR _ (SMP _ AUTH))) -> c == d12; _ -> False
        liftIO $ atomically $ case race of
          -- after the deletion of the device connection: the fence check of the thread is of the devices that are left
          RRSubOnItsWay -> writeTVar (leaseTestHeldDelay a1) (Just (bId, 2000000)) >> writeTVar (leaseTestSubDelay a1) (Just (bId, knobDelay))
          _ -> writeTVar (leaseTestHeldDelay a1) (Just (bId, knobDelay))
        t0 <- liftIO getCurrentTime
        liftIO (timeout 20000000 $ runExceptT $ deleteConnection a1 d12) >>= \case
          Just (Right ()) -> pure ()
          r -> liftIO $ expectationFailure $ "check 2: the deletion of the device connection: " <> show r
        t1 <- liftIO getCurrentTime
        -- check 2: the deletion did not wait for the subscription (its fence check, its SUB)
        liftIO $ when (diffUTCTime t1 t0 >= 3) $ expectationFailure $ "check 2: the deletion waited for the subscription: " <> show (diffUTCTime t1 t0)
        -- check 3: the first device has the connection again
        ConnLease {holds} <- liftIO $ withTransaction (store $ agentEnv a1) (`getConnLease` bId)
        liftIO $ unless holds $ expectationFailure "check 3: the first device did not take the grant back"
        case race of
          RRConnDeleted -> do
            deleteConnection a1 bId
            liftIO $ threadDelay $ knobDelay + 4000000
            evs <- readTVarIO ev1
            -- check 4: the client got the error of the subscription
            liftIO $ unless (any (\case ("", c, AEvt SAEConn (ERR _)) -> c == bId; _ -> False) evs) $
              expectationFailure $ "check 4: no ERR for the connection; events: " <> show evs
            -- check 5: and no LEASE True
            checkEq "check 5: the lease events of the first device" (leasesOf bId evs) [False]
          _ -> do
            -- check 4: the SUB of the first device is on its way (the knob was used: after the held check)
            when (race == RRSubOnItsWay) $
              liftIO (timeout 10000000 $ atomically $ readTVar (leaseTestSubDelay a1) >>= checkSTM . isNothing)
                >>= maybe (liftIO $ expectationFailure "check 4: the subscription of the first device did not start") pure
            t2 <- liftIO getCurrentTime
            requestConnection a3 1 bId
            -- check 5: the third device gets the connection
            waitEvt "check 5: the third device did not get the connection" ev3 $ leaseEvt bId True
            -- after the SUB of the first device was sent, and after the thread of the first device ended
            t3 <- liftIO getCurrentTime
            let waitMore = fromIntegral knobDelay / 1000000 + 2 - diffUTCTime t3 t2
            liftIO $ when (waitMore > 0) $ threadDelay $ round (waitMore * 1000000)
            -- check 6: the third device gets the message of the peer, and the router did not end its subscription
            (mId, _) <- A.sendMessage b aId PQEncOn SMP.noMsgFlags "to the third device"
            waitEvt "check 6: the peer did not send" evb $ \case ("", c, AEvt SAEConn (A.SENT m _)) -> c == aId && m == mId; _ -> False
            waitEvt "check 6: the third device got neither the message nor END" ev3 $ \t -> isEnd bId t || isJust (msgOf bId t)
            evs3 <- readTVarIO ev3
            liftIO $ when (any (isEnd bId) evs3) $ expectationFailure "check 6: the router ended the subscription of the third device (END)"
            forM_ [rId | Just rId <- map (msgOf bId) evs3] $ \rId -> ackMessage a3 bId rId Nothing
            -- check 7: the first device said LEASE True after the reclaim only when it subscribed, before it gave the connection
            evs1 <- readTVarIO ev1
            checkEq "check 7: the lease events of the first device" (leasesOf bId evs1) $
              if race == RRSubOnItsWay then [False, True, False] else [False, False]
  where
    knobDelay = 6000000
    db4 = "smp-agent4-reclaim-subscribe-" <> show race <> ".test.protocol.db"
    withEvents :: AgentClient -> (TVar [ATransmission] -> IO a) -> IO a
    withEvents c action = do
      ev <- newTVarIO ([] :: [ATransmission])
      withAsync (forever (pGet c >>= \t -> atomically $ modifyTVar' ev (<> [t])) :: IO ()) $ \_ -> action ev
    waitEvt :: String -> TVar [ATransmission] -> (ATransmission -> Bool) -> ExceptT AgentErrorType IO ()
    waitEvt check ev p =
      liftIO $ timeout 30_000000 (atomically $ readTVar ev >>= checkSTM . any p) >>= \case
        Just () -> pure ()
        Nothing -> readTVarIO ev >>= \ts -> expectationFailure $ check <> " in 30 seconds; events: " <> show ts
    leasesOf :: ConnId -> [ATransmission] -> [Bool]
    leasesOf connId evs = [h | Just h <- map (leaseOf connId) evs]
    leaseOf :: ConnId -> ATransmission -> Maybe Bool
    leaseOf connId = \case
      ("", c, AEvt SAEConn (LEASE h)) | c == connId -> Just h
      _ -> Nothing
    isEnd :: ConnId -> ATransmission -> Bool
    isEnd connId = \case
      ("", c, AEvt SAEConn END) -> c == connId
      _ -> False
    msgOf :: ConnId -> ATransmission -> Maybe AgentMsgId
    msgOf connId = \case
      ("", c, AEvt SAEConn (Msg' rId _ "to the third device")) | c == connId -> Just rId
      _ -> Nothing

data ReclaimRace = RRSubOnItsWay | RRGivenFirst | RRConnDeleted
  deriving (Eq, Show)

testForcedTakeover :: HasTestEnv => IO ()
testForcedTakeover =
  withAgent 1 aCfg initAgentServers testDB $ \a1 ->
    withAgent 2 agentCfg initAgentServers testDB2 $ \b ->
      withAgent 3 aCfg initAgentServers testDB3 $ \a2 -> runRight_ $ do
        (aId, bId) <- makeConnection a1 b
        (d1, d2) <- makeConnection a1 a2
        confirmDevices a1 d2 a2 d1
        exchangeGreetings a1 bId b aId
        -- the second device has the connection
        requestConnection a2 1 bId
        getUntil a1 $ \case ("", c, AEvt SAEConn (LEASE False)) -> c == bId; _ -> False
        getUntil a2 $ \case ("", c, AEvt SAEConn (LEASE True)) -> c == bId; _ -> False
        -- the user forgets the second device on the first one, which takes the connection by force
        forgetDeviceConnection a1 d2
        t0 <- liftIO getCurrentTime
        True <- takeConnectionForced a1 1 bId
        -- the forgotten device reads the notice and stops
        getUntil a2 $ \case ("", c, AEvt SAEConn (LEASE False)) -> c == bId; _ -> False
        Left (CONN NOT_HELD _) <- tryError $ A.sendMessage a2 bId PQEncOn SMP.noMsgFlags "not sent"
        -- the first device holds after the wait (interval 2 s, grace 0.5 s, clock tolerance 2 s)
        getUntil a1 $ \case ("", c, AEvt SAEConn (LEASE True)) -> c == bId; _ -> False
        t1 <- liftIO getCurrentTime
        liftIO $ diffUTCTime t1 t0 >= 4.5 `shouldBe` True
        -- the keys are agreed again with the peer
        getUntil b $ ratchetSyncP' aId RSOk
        getUntil a1 $ ratchetSyncP' bId RSOk
        (mId, _) <- A.sendMessage a1 bId PQEncOn SMP.noMsgFlags "after the takeover"
        getUntil a1 $ \case ("", c, AEvt SAEConn (A.SENT m _)) -> c == bId && m == mId; _ -> False
        getUntil b $ \case ("", c, AEvt SAEConn (Msg' _ _ "after the takeover")) -> c == aId; _ -> False
        -- the forgotten device gets nothing when it asks
        requestConnection a2 1 bId
        liftIO $ threadDelay 2000000
        ConnLease {holds = holds2} <- liftIO $ withTransaction (store $ agentEnv a2) (`getConnLease` bId)
        ConnLease {holds = holds1} <- liftIO $ withTransaction (store $ agentEnv a1) (`getConnLease` bId)
        liftIO $ (holds1, holds2) `shouldBe` (True, False)
        log1 <- liftIO $ withTransaction (store $ agentEnv a1) (`getLeaseLog` bId)
        log2 <- liftIO $ withTransaction (store $ agentEnv a2) (`getLeaseLog` bId)
        liftIO $ do
          map logEvent log1 `shouldBe` [LLGranted, LLForcing, LLForced]
          map logEvent log2 `shouldBe` [LLAccepted, LLForcedAway]
  where
    aCfg = agentCfg {leaseFence = FenceConfig {fenceInterval = 2, fenceGrace = 0.5}, messageRetryInterval = fastMessageRetryInterval}
    -- the next event that matches, within 30 seconds; the others are skipped
    getUntil :: HasCallStack => AgentClient -> (ATransmission -> Bool) -> ExceptT AgentErrorType IO ()
    getUntil c p = liftIO $ timeout 30000000 loop >>= maybe (expectationFailure "no matching event in 30 seconds") pure
      where
        loop = pGet c >>= \t -> unless (p t) loop

-- | E9vf1 (E9v finding 1; E8, F28): each device takes its epochs from its own view (n + 1 of the epoch that it
-- knows), so the counter of an older chain can be above the counters of the chain of a forced takeover. A and B pass
-- the connection to each other three times, so the epoch that B knows, (8, B), is well above the view of C, which had
-- the connection before them, (2, C). The user forgets A on C, and C takes the connection by force at (3, C). B reads
-- the notice. With the maximum of the epochs it kept (8, B) and refused the grant (4, C) of C, which had dropped its
-- ratchet: no device had the connection. Now the notice of a newer chain sets the epoch to the chain's start, and B
-- gets the connection.
testForcedEpochOwnView :: HasTestEnv => IO ()
testForcedEpochOwnView =
  withEpochDevices True "smp-agent4-epoch-own-view.test.protocol.db" aCfgE $ \(a1, q1) (b, qb) (a2, q2) (a3, q3) (aId, bId, d31) -> do
    let give check fromQ to = giveConn check fromQ to bId (b, qb) aId
    -- check 1: C has the connection once and gives it back: C knows (2, C)
    give "check 1, to C" q1 (a3, q3)
    give "check 1, back to A" q3 (a1, q1)
    -- check 2: A and B pass it to each other three times: A has it at (8, B)
    forM_ ([1 .. 3] :: [Int]) $ \i -> do
      give ("check 2." <> show i <> ", to B") q1 (a2, q2)
      give ("check 2." <> show i <> ", to A") q2 (a1, q1)
    epochCounters "check 3" bId [(a1, 8), (a2, 8), (a3, 2)]
    -- the user forgets A on C, and C takes the connection by force
    forgetDeviceConnection a3 d31
    True <- takeConnectionForced a3 1 bId
    -- check 4: A reads the notice and stops; C holds after the wait and agrees new keys with the peer
    untilEvtQ "check 4, A stops" q1 $ leaseEvt bId False
    untilEvtQ "check 4, C holds" q3 $ leaseEvt bId True
    untilEvtQ "check 4, C agrees keys" q3 $ ratchetSyncP' bId RSOk
    untilEvtQ "check 4, the peer agrees keys" qb $ ratchetSyncP' aId RSOk
    ConnLease {epoch = forced} <- liftIO $ withTransaction (store $ agentEnv a3) (`getConnLease` bId)
    checkEq "check 4, the forced epoch" (epochN forced) 3
    -- check 5: B read the notice: the chain is C's, and B's epoch is its start, not (8, B)
    ConnLease {epoch = epoch2, fs = fs2} <- leaseWhen "check 5, B read the notice" a2 bId $ \ConnLease {fs} -> fs == forced
    checkEq "check 5, the epoch on B" (epoch2, fs2) (forced, forced)
    -- check 6: B asks and gets the connection from C, at (4, C), and sends with it
    give "check 6, to B" q3 (a2, q2)
    -- check 7: B holds and C does not
    holdsOn "check 7" bId [(a1, False), (a2, True), (a3, False)]
    log2 <- liftIO $ withTransaction (store $ agentEnv a2) (`getLeaseLog` bId)
    checkEq "check 7, B's last move" (take 1 $ reverse $ leaseMoves log2) [LLAccepted]

-- | E9vf1 (E8, F28: the route that TLC found, shorter than E9v's): C takes the connection by force while A still
-- holds it, and A gives it to B in its own chain before A or B read the notice (here: C has no network while it
-- starts the takeover, so its notices wait). B holds it at (5, A), above the epoch of the takeover (3, C) and above the
-- grant that C makes after it. Then the notices go: B stops, C holds after the wait and gives the connection to B,
-- which must take it.
testForcedEpochOldChainGrants :: HasTestEnv => IO ()
testForcedEpochOldChainGrants =
  withEpochDevices True "smp-agent4-epoch-old-chain.test.protocol.db" aCfgE {userOfflineDelay = 0} $ \(a1, q1) (b, qb) (a2, q2) (a3, q3) (aId, bId, _) -> do
    let give check fromQ to = giveConn check fromQ to bId (b, qb) aId
    -- check 1: C has the connection once and gives it back: C knows (2, C)
    give "check 1, to C" q1 (a3, q3)
    give "check 1, back to A" q3 (a1, q1)
    -- check 2: A and B pass it once: A has it at (4, B)
    give "check 2, to B" q1 (a2, q2)
    give "check 2, to A" q2 (a1, q1)
    epochCounters "check 3" bId [(a1, 4), (a2, 4), (a3, 2)]
    -- C starts the takeover without network: its notices wait in its queues
    liftIO $ setUserNetworkInfo a3 $ UserNetworkInfo UNNone False
    True <- takeConnectionForced a3 1 bId
    -- check 4: A still holds, and gives the connection to B in its chain (5, A); B takes it and sends
    give "check 4, to B before the notices" q1 (a2, q2)
    epochCounters "check 5" bId [(a1, 5), (a2, 5), (a3, 3)]
    -- check 6: the notices go: B stops; C holds after the wait and agrees new keys with the peer
    liftIO $ setUserNetworkInfo a3 $ UserNetworkInfo UNOther True
    untilEvtQ "check 6, B stops" q2 $ leaseEvt bId False
    untilEvtQ "check 6, C holds" q3 $ leaseEvt bId True
    untilEvtQ "check 6, C agrees keys" q3 $ ratchetSyncP' bId RSOk
    untilEvtQ "check 6, the peer agrees keys" qb $ ratchetSyncP' aId RSOk
    -- check 7: B's epoch is the start of C's chain, not (5, A)
    ConnLease {epoch = forced} <- liftIO $ withTransaction (store $ agentEnv a3) (`getConnLease` bId)
    ConnLease {epoch = epoch2, fs = fs2} <- leaseWhen "check 7, B read the notice" a2 bId $ \ConnLease {fs} -> fs == forced
    checkEq "check 7, the epoch on B" (epochN forced, epoch2, fs2) (3, forced, forced)
    -- check 8: B asks (C may give it for B's request of check 4 already) and gets the connection from C, at (4, C)
    give "check 8, to B" q3 (a2, q2)
    holdsOn "check 9" bId [(a1, False), (a2, True), (a3, False)]

-- | E9vf1 (E8, F28): the first part of the rule, a grant of a newer chain is taken whatever its epoch. As
-- testForcedEpochOwnView, but C has no connection to B, and A is not forgotten: B never gets the notice of C, as if
-- it were still on its way (the model lets a grant overtake a notice that comes from another device). A reads the
-- notice and gets the connection from C at (4, C) (the second part of the rule: A's epoch is the start of C's chain),
-- and gives it to B at (5, A) in C's chain. B knows (8, B) of the older chain and no forced takeover: before, it
-- refused the grant because (5, A) is not above (8, B).
testForcedEpochNewerChainFirst :: HasTestEnv => IO ()
testForcedEpochNewerChainFirst =
  withEpochDevices False "smp-agent4-epoch-newer-chain.test.protocol.db" aCfgE $ \(a1, q1) (b, qb) (a2, q2) (a3, q3) (aId, bId, _) -> do
    let give check fromQ to = giveConn check fromQ to bId (b, qb) aId
    -- check 1: C has the connection once and gives it back: C knows (2, C)
    give "check 1, to C" q1 (a3, q3)
    give "check 1, back to A" q3 (a1, q1)
    -- check 2: A and B pass it to each other three times: A has it at (8, B)
    forM_ ([1 .. 3] :: [Int]) $ \i -> do
      give ("check 2." <> show i <> ", to B") q1 (a2, q2)
      give ("check 2." <> show i <> ", to A") q2 (a1, q1)
    epochCounters "check 3" bId [(a1, 8), (a2, 8), (a3, 2)]
    True <- takeConnectionForced a3 1 bId
    -- check 4: A reads the notice and stops; C holds after the wait and agrees new keys with the peer
    untilEvtQ "check 4, A stops" q1 $ leaseEvt bId False
    untilEvtQ "check 4, C holds" q3 $ leaseEvt bId True
    untilEvtQ "check 4, C agrees keys" q3 $ ratchetSyncP' bId RSOk
    untilEvtQ "check 4, the peer agrees keys" qb $ ratchetSyncP' aId RSOk
    ConnLease {epoch = forced} <- liftIO $ withTransaction (store $ agentEnv a3) (`getConnLease` bId)
    -- check 5: A asks and gets the connection from C (its epoch was the start of C's chain), and sends with it
    give "check 5, to A" q3 (a1, q1)
    -- check 6: B knows nothing of the takeover
    ConnLease {epoch = epoch2, fs = fs2} <- liftIO $ withTransaction (store $ agentEnv a2) (`getConnLease` bId)
    checkEq "check 6, B's lease" (epochN epoch2, fs2) (8, noEpoch)
    -- check 7: B asks and gets the connection from A, in C's chain, and sends with it
    give "check 7, to B" q1 (a2, q2)
    ConnLease {epoch = epoch2', fe = fe2', fs = fs2'} <- liftIO $ withTransaction (store $ agentEnv a2) (`getConnLease` bId)
    checkEq "check 8, B's lease" (epochN epoch2', fe2', fs2') (5, forced, forced)
    holdsOn "check 8" bId [(a1, False), (a2, True), (a3, False)]

aCfgE :: HasTestEnv => AgentConfig
aCfgE = agentCfg {leaseFence = FenceConfig {fenceInterval = 2, fenceGrace = 0.5}, messageRetryInterval = fastMessageRetryInterval}

-- | E9vf1: three devices of one user, A (the first agent, which has the connection to the peer), B and C, with the
-- given config, and the peer. A is connected with B and with C, and B with C when linkBC. The test gets each agent
-- with its events, read in a thread of their own into a queue without a limit (an agent whose events are not read
-- stops delivering, tbqSize = 4, and these tests wait on one agent while the others work), and the connection id
-- of the peer, the connection id of the devices and the connection of C to A.
withEpochDevices ::
  HasTestEnv =>
  Bool ->
  FilePath ->
  AgentConfig ->
  ((AgentClient, TQueue ATransmission) -> (AgentClient, TQueue ATransmission) -> (AgentClient, TQueue ATransmission) -> (AgentClient, TQueue ATransmission) -> (ConnId, ConnId, ConnId) -> ExceptT AgentErrorType IO ()) ->
  IO ()
withEpochDevices linkBC db4 cfg3 test =
  withAgent 1 aCfgE initAgentServers testDB $ \a1 ->
    withAgent 2 agentCfg initAgentServers testDB2 $ \b ->
      withAgent 3 aCfgE initAgentServers testDB3 $ \a2 ->
        withAgent 4 cfg3 initAgentServers (testPath db4) $ \a3 -> do
          conns <- runRight $ do
            (aId, bId) <- makeConnection a1 b
            -- makeConnection gives the id that its second agent uses first
            (d21, d12) <- makeConnection a1 a2
            (d31, d13) <- makeConnection a1 a3
            confirmDevices a1 d12 a2 d21
            confirmDevices a1 d13 a3 d31
            when linkBC $ do
              (d32, d23) <- makeConnection a2 a3
              confirmDevices a2 d23 a3 d32
            exchangeGreetings a1 bId b aId
            pure (aId, bId, d31)
          withEvents a1 $ \q1 -> withEvents b $ \qb -> withEvents a2 $ \q2 -> withEvents a3 $ \q3 ->
            runRight_ $ test (a1, q1) (b, qb) (a2, q2) (a3, q3) conns
  where
    withEvents :: AgentClient -> (TQueue ATransmission -> IO a) -> IO a
    withEvents c action = do
      q <- newTQueueIO
      t <- forkIO $ forever $ pGet c >>= atomically . writeTQueue q
      action q `finally` killThread t

-- | E9vf1: the device asks for the connection, the device that has it (its events are fromQ) gives it, and the device
-- that asked sends with it to the peer, which reads it (a device that got a connection gives it on only after it sent,
-- or 10 seconds later).
giveConn :: HasCallStack => String -> TQueue ATransmission -> (AgentClient, TQueue ATransmission) -> ConnId -> (AgentClient, TQueue ATransmission) -> ConnId -> ExceptT AgentErrorType IO ()
giveConn check fromQ (to, toQ) connId (b, qb) peerConnId = do
  requestConnection to 1 connId
  untilEvtQ (check <> ", given") fromQ $ leaseEvt connId False
  untilEvtQ (check <> ", got") toQ $ leaseEvt connId True
  let body = B.pack check
  (mId, _) <- A.sendMessage to connId PQEncOn SMP.noMsgFlags body
  untilEvtQ (check <> ", sent") toQ $ \case ("", c, AEvt SAEConn (A.SENT m _)) -> c == connId && m == mId; _ -> False
  rId <- liftIO $ timeout 30000000 (received body) >>= maybe (expectationFailure (check <> ": the peer got no message in 30 seconds") >> pure 0) pure
  ackMessage b peerConnId rId Nothing
  where
    received body =
      atomically (readTQueue qb) >>= \case
        ("", cId, AEvt SAEConn (Msg' rId _ body')) | cId == peerConnId && body' == body -> pure rId
        _ -> received body

-- the next event in the queue that matches, within 30 seconds; the others are skipped
untilEvtQ :: HasCallStack => String -> TQueue ATransmission -> (ATransmission -> Bool) -> ExceptT AgentErrorType IO ()
untilEvtQ check q p = liftIO $ timeout 30000000 loop >>= maybe (expectationFailure $ check <> ": no matching event in 30 seconds") pure
  where
    loop = atomically (readTQueue q) >>= \t -> unless (p t) loop

leaseEvt :: ConnId -> Bool -> ATransmission -> Bool
leaseEvt connId held = \case
  ("", c, AEvt SAEConn (LEASE held')) -> c == connId && held' == held
  _ -> False

-- the counters of the epochs that the devices know for the connection
epochCounters :: HasCallStack => String -> ConnId -> [(AgentClient, Int64)] -> ExceptT AgentErrorType IO ()
epochCounters check connId expected = do
  ns <- forM expected $ \(c, _) -> (\ConnLease {epoch} -> epochN epoch) <$> liftIO (withTransaction (store $ agentEnv c) (`getConnLease` connId))
  checkEq check ns (map snd expected)

-- whether the devices hold the connection
holdsOn :: HasCallStack => String -> ConnId -> [(AgentClient, Bool)] -> ExceptT AgentErrorType IO ()
holdsOn check connId expected = do
  hs <- forM expected $ \(c, _) -> (\ConnLease {holds} -> holds) <$> liftIO (withTransaction (store $ agentEnv c) (`getConnLease` connId))
  checkEq check hs (map snd expected)

-- a value of the check, with the check in the failure
checkEq :: (HasCallStack, Eq a, Show a) => String -> a -> a -> ExceptT AgentErrorType IO ()
checkEq check actual expected = liftIO $ (check, actual) `shouldBe` (check, expected)

-- the lease of the connection on the device once it matches, within 10 seconds
leaseWhen :: HasCallStack => String -> AgentClient -> ConnId -> (ConnLease -> Bool) -> ExceptT AgentErrorType IO ConnLease
leaseWhen check c connId p = liftIO $ loop (100 :: Int)
  where
    loop n = do
      l <- withTransaction (store $ agentEnv c) (`getConnLease` connId)
      if p l
        then pure l
        else if n <= 0 then expectationFailure (check <> ": " <> show l) >> pure l else threadDelay 100000 >> loop (n - 1)

-- | E9vf2 (E9v finding 2; Lease.tla SendRK, where Subscribe and RK are one step from the stored state needsync): the
-- agent of the device that takes the connection by force stops right after the transaction that holds it (a test
-- setting: the ratchet key is not given to the delivery, nothing is subscribed, no LEASE event), and is started
-- again. The agreement of the keys with the peer was started in that transaction: after the start the ratchet key
-- that waited is delivered, the keys are agreed and the device sends. Before, the agreement was started after that
-- transaction, and an agent that stopped in between held the connection without a ratchet and with RSOk for good.
-- With requestInWindow, a third device of the user asks for the connection while the first device holds it and the
-- keys are not agreed (Lease.tla ProcessG req: rat # 0 and sync = ok): the connection is not given then, and after
-- the keys are agreed it is given with the ratchet, and the third device sends to the peer.
testForcedTakeStopped :: HasTestEnv => Bool -> IO ()
testForcedTakeStopped requestInWindow =
  withAgent 2 agentCfg initAgentServers testDB2 $ \b ->
    withAgent 3 aCfg initAgentServers testDB3 $ \a2 ->
      withAgent 4 aCfg initAgentServers (testPath db4) $ \a3 -> do
        (aId, bId) <- withAgent 1 aCfg {leaseForceStopAfterTake = True} initAgentServers testDB $ \a1 -> do
          (aId', bId', d2) <- runRight $ do
            (aId', bId') <- makeConnection a1 b
            (d1, d2) <- makeConnection a1 a2
            (e1, e3) <- makeConnection a1 a3
            confirmDevices a1 d2 a2 d1
            confirmDevices a1 e3 a3 e1
            exchangeGreetings a1 bId' b aId'
            pure (aId', bId', d2)
          -- the events of every agent are read all the time: a queue of events holds 4
          withEvents a1 $ \ev1 -> withEvents a2 $ \ev2 -> withEvents a3 $ \_ -> withEvents b $ \_ -> do
            -- the second device has the connection
            runRight_ $ requestConnection a2 1 bId'
            waitEvt "setup: the first device gave the connection" ev1 $ isLease bId' False
            waitEvt "setup: the second device got the connection" ev2 $ isLease bId' True
            -- the user forgets the second device on the first one, which takes the connection by force
            runRight_ $ forgetDeviceConnection a1 d2
            True <- runRight $ takeConnectionForced a1 1 bId'
            waitEvt "setup: the second device stopped" ev2 $ isLease bId' False
            -- check 1: the takeover ended (the first device holds), and the agent stopped right after the transaction
            -- that holds the connection: its client got no LEASE event
            waitHeld a1 bId'
            leaseTrue <- any (isLease bId' True) <$> readTVarIO ev1
            when leaseTrue $ expectationFailure "check 1: the client got LEASE True, the agent did not stop after the transaction"
            -- check 2: a request of the third device now is refused: the keys are not agreed, there is no ratchet
            when requestInWindow $ do
              runRight_ $ requestConnection a3 1 bId'
              threadDelay 5000000
              ConnLease {holds} <- withTransaction (store $ agentEnv a1) (`getConnLease` bId')
              log1 <- map logEvent <$> withTransaction (store $ agentEnv a1) (`getLeaseLog` bId')
              unless (holds && LLGranted `notElem` dropWhile (/= LLForced) log1) $
                expectationFailure $ "check 2: the connection was given before the keys were agreed: holds " <> show holds <> ", log " <> show log1
            -- check 3: the agreement of the keys started in the transaction that holds the connection
            ConnectionStats {ratchetSyncState} <- runRight $ getConnectionServers a1 bId'
            unless (ratchetSyncState == RSStarted) $
              expectationFailure $ "check 3: the agreement of the keys did not start with the takeover: " <> show ratchetSyncState
          pure (aId', bId')
        -- the agent is started again
        withAgent 1 aCfg initAgentServers testDB $ \a1 ->
          withEvents a1 $ \ev1 -> withEvents a2 $ \_ -> withEvents a3 $ \ev3 -> withEvents b $ \evb -> do
            runRight_ $ subscribeAllConnections a1 False Nothing
            -- check 4: the connection is held after the start (the client asks: it got no LEASE event)
            leases <- runRight $ connectionLeases a1 1
            unless (lookup bId leases == Just True) $ expectationFailure $ "check 4: the connection is not held after the start: " <> show leases
            -- check 5: the ratchet key that waited is delivered, and the keys are agreed with the peer
            waitEvt "check 5: the peer did not agree the keys" evb $ ratchetSyncP' aId RSOk
            waitEvt "check 5: the first device did not agree the keys" ev1 $ ratchetSyncP' bId RSOk
            if requestInWindow
              then do
                -- check 6: the third device asks again (as its client does while it waits) and gets the connection now
                askUntilLease a3 ev3 bId (6 :: Int)
                -- check 7: it got the ratchet: it sends to the peer
                sendTo a3 ev3 bId evb aId "from the third device" "check 7"
              else -- check 6: the first device sends to the peer
                sendTo a1 ev1 bId evb aId "after the restart" "check 6"
            -- check 8: the log of the first device
            log1 <- map logEvent <$> withTransaction (store $ agentEnv a1) (`getLeaseLog` bId)
            let expected :: [LeaseLogEvent]
                expected = [LLGranted, LLForcing, LLForced] <> [LLGranted | requestInWindow]
            unless (filter (not . isRefused) log1 == expected) $ expectationFailure $ "check 8: the lease log of the first device: " <> show log1
  where
    aCfg = agentCfg {leaseFence = FenceConfig {fenceInterval = 2, fenceGrace = 0.5}, messageRetryInterval = fastMessageRetryInterval}
    db4 = "smp-agent4-forced-take-" <> (if requestInWindow then "request" else "stopped") <> ".test.protocol.db"
    isLease :: ConnId -> Bool -> ATransmission -> Bool
    isLease conn h = \case
      ("", c, AEvt SAEConn (LEASE h')) -> c == conn && h' == h
      _ -> False
    isRefused :: LeaseLogEvent -> Bool
    isRefused = \case
      LLRefused _ -> True
      _ -> False
    withEvents :: AgentClient -> (TVar [ATransmission] -> IO a) -> IO a
    withEvents c action = do
      ev <- newTVarIO ([] :: [ATransmission])
      withAsync (forever (pGet c >>= \t -> atomically $ modifyTVar' ev (<> [t])) :: IO ()) $ \_ -> action ev
    waitEvt :: String -> TVar [ATransmission] -> (ATransmission -> Bool) -> IO ()
    waitEvt check ev p =
      timeout 60_000000 (atomically $ readTVar ev >>= checkSTM . any p) >>= \case
        Just () -> pure ()
        Nothing -> readTVarIO ev >>= \ts -> expectationFailure $ check <> " in 60 seconds; events: " <> show ts
    waitHeld :: AgentClient -> ConnId -> IO ()
    waitHeld c conn =
      timeout 30_000000 loop >>= \case
        Just () -> pure ()
        Nothing -> expectationFailure "check 1: the forced takeover did not end in 30 seconds"
      where
        loop = do
          ConnLease {holds} <- withTransaction (store $ agentEnv c) (`getConnLease` conn)
          unless holds $ threadDelay 100000 >> loop
    -- the client asks again while it waits (every 11 seconds)
    askUntilLease :: AgentClient -> TVar [ATransmission] -> ConnId -> Int -> IO ()
    askUntilLease c ev conn n = do
      runRight_ $ requestConnection c 1 conn
      timeout 11_000000 (atomically $ readTVar ev >>= checkSTM . any (isLease conn True)) >>= \case
        Just () -> pure ()
        Nothing
          | n > 0 -> askUntilLease c ev conn (n - 1)
          | otherwise -> expectationFailure "check 6: the third device did not get the connection after the keys were agreed"
    sendTo :: AgentClient -> TVar [ATransmission] -> ConnId -> TVar [ATransmission] -> ConnId -> MsgBody -> String -> IO ()
    sendTo from evFrom fromConn evTo toConn body check = do
      (mId, _) <- runRight $ A.sendMessage from fromConn PQEncOn SMP.noMsgFlags body
      waitEvt (check <> ": the message was not sent") evFrom $ \case
        ("", c, AEvt SAEConn (A.SENT m _)) -> c == fromConn && m == mId
        _ -> False
      waitEvt (check <> ": the peer did not get the message") evTo $ \case
        ("", c, AEvt SAEConn (Msg' _ _ body')) -> c == toConn && body' == body
        _ -> False

-- | E9vf2 (Lease.tla ProcessG req: rat # 0): a held connection without a ratchet is not given to a device that asks
-- for it. Here the state is made in the store: held, RSOk and no ratchet, as an agent that stopped inside a forced
-- takeover before E9vf2 left it. Before, the grant passed every guard and the device got a snapshot without a
-- ratchet that it could not use.
testGrantNoRatchet :: HasTestEnv => IO ()
testGrantNoRatchet = withAgentClients3 $ \a1 b a2 -> runRight_ $ do
  (aId, bId) <- makeConnection a1 b
  (d1, d2) <- makeConnection a1 a2
  confirmDevices a1 d2 a2 d1
  exchangeGreetings a1 bId b aId
  liftIO $ withTransaction (store $ agentEnv a1) $ \db ->
    DB.execute db "UPDATE ratchets SET ratchet_state = NULL WHERE conn_id = ?" (Only bId)
  requestConnection a2 1 bId
  liftIO $ threadDelay 3000000
  -- check 1: the first device still holds the connection
  ConnLease {holds} <- liftIO $ withTransaction (store $ agentEnv a1) (`getConnLease` bId)
  log1 <- liftIO $ map logEvent <$> withTransaction (store $ agentEnv a1) (`getLeaseLog` bId)
  liftIO $ unless holds $ expectationFailure $ "check 1: the connection without a ratchet was given: log " <> show log1
  -- check 2: the log says why
  let noRatchet = \case
        LLRefused why -> "no ratchet" `T.isInfixOf` why
        _ -> False
  liftIO $ unless (any noRatchet log1) $ expectationFailure $ "check 2: no refusal for the missing ratchet in the log: " <> show log1

-- | What holds a forced takeover: the test makes it before the takeover starts (the first device, the peer, the
-- second device, the connection of the first device to the peer, the connections of the two devices to each other,
-- and a second connection of the first device and the peer), and gets what the test does when the takeover started,
-- the action that ends what holds it, and a check after the takeover ended.
type ForcedStep = ExceptT AgentErrorType IO ()

type ForcedBlock = AgentClient -> AgentClient -> AgentClient -> ConnId -> (ConnId, ConnId) -> (ConnId, ConnId) -> ExceptT AgentErrorType IO (ForcedStep, ForcedStep, ForcedStep)

-- the invitation for a device that the user adds: the takeover ends when it is deleted
forcedPreparedDropped :: ForcedBlock
forcedPreparedDropped a1 _ _ _ _ _ = do
  (invId, _) <- createConnection a1 1 True SCMInvitation Nothing SMSubscribe
  A.prepareDeviceConnection a1 invId
  pure (pure (), deleteConnection a1 invId, pure ())

-- a connection that is prepared for a device (the peer of the test is the device here): the takeover ends when both
-- confirmed it, and the notice to this device aged too
forcedPreparedConfirmed :: ForcedBlock
forcedPreparedConfirmed a1 b _ _ _ (d3, d3') = do
  A.prepareDeviceConnection a1 d3
  -- as a device that is added does (confirmDevices): the agent reads the lease messages of the connection only then
  A.prepareDeviceConnection b d3'
  pure (pure (), setDeviceConnection a1 d3 >> setDeviceConnection b d3', pure ())

-- E8, F7, gap A: this device confirms the device while the takeover waits, and the device confirms this one later.
-- A notice that is sent in between is dropped there. The takeover ends only after the device got the notice when it
-- could process it: it has the epoch of the takeover in the notice that it keeps for a connection that it does not
-- have (the peer agent is the device here, and a device that was added gets its connections later, with grants).
-- E8, F9: the notice stays when another user of that agent is deleted, and the device does not take by force the
-- connection that it does not have: the device that took it keeps it.
forcedConfirmedLate :: HasTestEnv => ForcedBlock
forcedConfirmedLate a1 b _ bId _ (d3, d3') = do
  A.prepareDeviceConnection a1 d3
  -- As a device that is added does (confirmDevices). Without it the agent of the peer gave the confirmation of the
  -- first device to its client as a message (the connection was not a device connection there yet), nobody
  -- acknowledged it, and the router delivered nothing after it: the notice of the takeover was never read.
  A.prepareDeviceConnection b d3'
  pure (setDeviceConnection a1 d3, setDeviceConnection b d3', notified)
  where
    lease c = liftIO $ withTransaction (store $ agentEnv c) (`getConnLease` bId)
    notice = liftIO $ withTransaction (store $ agentEnv b) $ \db -> getLeaseNotice db 1 bId
    notified = do
      l1@ConnLease {epoch = e, holds} <- lease a1
      fs <- notice
      -- DIAG: what the peer has when the check below fails
      unless ((holds, fs) == (True, e)) . liftIO $ do
        notices :: [(T.Text, Int64, Int64, T.Text)] <- withTransaction (store $ agentEnv b) (`DB.query_` "SELECT hex(conn_id), user_id, epoch_n, hex(epoch_dev) FROM lease_notices")
        devices :: [(T.Text, Int64, Int64, Int64)] <- withTransaction (store $ agentEnv b) (`DB.query_` "SELECT hex(conn_id), lease_version, peer_confirmed, forgotten FROM device_conns")
        putStrLn $ "DIAG forcedConfirmedLate: the peer's lease_notices (conn_id, user_id, epoch_n, epoch_dev) = " <> show notices
        putStrLn $ "DIAG forcedConfirmedLate: the peer's device_conns (conn_id, lease_version, peer_confirmed, forgotten) = " <> show devices
        putStrLn $ "DIAG forcedConfirmedLate: the connection that was taken = " <> show bId <> ", the peer's device connection = " <> show d3'
      liftIO $ (holds, fs) `shouldBe` (True, e)
      user2 <- createUser b False [noAuthSrvCfg testSMPServer] [noAuthSrvCfg testXFTPServer]
      deleteUser b user2 False
      notice >>= \fs' -> liftIO $ fs' `shouldBe` e
      False <- takeConnectionForced b 1 bId
      liftIO $ threadDelay 1000000
      log3 <- liftIO $ withTransaction (store $ agentEnv b) (`getLeaseLog` bId)
      liftIO $ map logEvent log3 `shouldBe` []
      l1' <- lease a1
      liftIO $ (holdsOf l1', epochOf l1') `shouldBe` (True, epochOf l1)
    holdsOf ConnLease {holds} = holds
    epochOf ConnLease {epoch} = epoch

-- a message of a device that the client did not acknowledge: the takeover ends when it does
forcedDeviceMsgUnread :: ForcedBlock
forcedDeviceMsgUnread a1 _ a2 _ (d1, d2) _ = do
  void $ sendDeviceMessage a2 d1 SMP.noMsgFlags "not read"
  rId <- liftIO (timeout 30000000 received) >>= maybe (liftIO (expectationFailure "no message of the device in 30 seconds") >> pure 0) pure
  pure (pure (), ackMessage a1 d2 rId Nothing, pure ())
  where
    received =
      pGet a1 >>= \case
        ("", c, AEvt SAEConn (Msg' rId _ "not read")) | c == d2 -> pure rId
        _ -> received

-- E9m (E8, F19): the client lost a message of its main device and waits for the list of the devices: the takeover
-- ends when it says that it has it
forcedListWait :: ForcedBlock
forcedListWait a1 _ _ _ _ _ = do
  liftIO $ setUserDevicesListWait a1 1 True
  pure (pure (), liftIO $ setUserDevicesListWait a1 1 False, pure ())

-- | E8, F9 (E9m): the client knows more connections than the agent has (from the copy of the profile, from the lists
-- of other devices). A forced takeover of a connection that the agent does not have is refused: not without a lease,
-- not with a lease that says "not held" (it stays after a connection was deleted, until a user is deleted), and
-- not after a notice of a forced takeover was recorded for it. Here the peer agent asks for the connection under the
-- id that the first agent has for it.
testForcedTakeoverNotHad :: HasTestEnv => IO ()
testForcedTakeoverNotHad =
  withAgentClients2 $ \a b -> runRight_ $ do
    (aId, bId) <- makeConnection a b
    exchangeGreetings a bId b aId
    False <- takeConnectionForced b 1 bId
    liftIO $ withTransaction (store $ agentEnv b) $ \db -> setConnHolds db bId False
    False <- takeConnectionForced b 1 bId
    notHad b bId
    liftIO $ withTransaction (store $ agentEnv b) $ \db -> setLeaseNotice db 1 bId (Epoch 3 "device")
    False <- takeConnectionForced b 1 bId
    notHad b bId
    e <- liftIO $ withTransaction (store $ agentEnv b) $ \db -> getLeaseNotice db 1 bId
    liftIO $ e `shouldBe` Epoch 3 "device"
    -- the device that has the connection keeps it
    ConnLease {holds} <- liftIO $ withTransaction (store $ agentEnv a) (`getConnLease` bId)
    liftIO $ holds `shouldBe` True
  where
    -- no takeover was started: the lease is as it was, and nothing is in the log
    notHad c connId = do
      liftIO $ threadDelay 500000
      ConnLease {holds, epoch, fe} <- liftIO $ withTransaction (store $ agentEnv c) (`getConnLease` connId)
      liftIO $ (holds, epoch, fe) `shouldBe` (False, noEpoch, noEpoch)
      log' <- liftIO $ withTransaction (store $ agentEnv c) (`getLeaseLog` connId)
      liftIO $ map logEvent log' `shouldBe` []

-- | A device that left the profile (it read its removal) takes no connection by force: the takeover is refused and
-- nothing changes. When it is a device of the profile again, the takeover starts.
testForcedTakeoverLeft :: HasTestEnv => IO ()
testForcedTakeoverLeft =
  withAgentClients2 $ \a b -> runRight_ $ do
    (aId, bId) <- makeConnection a b
    exchangeGreetings a bId b aId
    -- the connection is not held by this device, as after it gave it away
    liftIO $ withTransaction (store $ agentEnv a) $ \db -> setConnHolds db bId False
    setLeaseUserLeft a 1 True
    Left (A.CMD PROHIBITED _) <- tryError $ takeConnectionForced a 1 bId
    liftIO $ threadDelay 500000
    ConnLease {holds, epoch, fe} <- liftIO $ withTransaction (store $ agentEnv a) (`getConnLease` bId)
    liftIO $ (holds, epoch, fe) `shouldBe` (False, noEpoch, noEpoch)
    log1 <- liftIO $ withTransaction (store $ agentEnv a) (`getLeaseLog` bId)
    liftIO $ map logEvent log1 `shouldBe` []
    setLeaseUserLeft a 1 False
    True <- takeConnectionForced a 1 bId
    log1' <- liftIO $ withTransaction (store $ agentEnv a) (`getLeaseLog` bId)
    liftIO $ take 1 (map logEvent log1') `shouldBe` [LLForcing]

-- | How the first device of testForcedGrantQueued gets the connection back (E9vf7: GBDelete).
data GrantBack = GBForce | GBRequest | GBDelete
  deriving (Eq, Show)

-- | E9g3 (#228): the first device gave the connection to the second device, which is offline, and takes it back by
-- force. The router keeps 4 messages in a queue (128 at the routers).
--
-- lastPartWaits = False: a grant of 12 parts or more. The router took the first parts and refused the next one
-- (QUOTA); the last part was never tried. The notice of a forced takeover waits behind the parts, and the router
-- cannot accept it before the second device read its queue: the takeover would not end while that device is
-- offline. The first device must have the connection again in bounded time, with the keys that it had (no forced
-- takeover is needed: the second device cannot get a grant whose last part no router has), get what the contact
-- sent in the meantime, send and receive. The second device comes back, reads the parts that the router has, and
-- does not get the connection; then it asks for it and gets it with a new grant.
--
-- lastPartWaits = True: a grant of 5 parts. The router took 4 and refused the last one, which the first device
-- tries again and again: it may be accepted at any time, so the first device does not treat the grant as not sent.
-- Its forced takeover starts and does not end while the second device is offline (the limit that stays, see
-- research/E9g-grant-size.md in the planning repo): its notice is not at the router. When the second device comes
-- back it gets the grant, then the notice, and stops; the first device holds after the wait of the takeover.
--
-- GBRequest (with lastPartWaits = False): the first device asks for the connection (requestConnection, as the chat
-- does for a send in a conversation that this device gave away) instead of taking it by force. It takes the grant
-- back as above, and sends no request to the second device (E8, F16): nothing is put into that queue.
--
-- GBDelete (with lastPartWaits = False, E9vf7): the first device deletes the connection to the second device, after
-- its deliveries (waitDelivery, as the chat deletes the connections to the devices when it leaves). It takes the
-- grant back (reclaimGrants, with the check of withdrawGrant) and deletes the parts that wait: when the second
-- device comes back it reads the parts that the router has, then the part that was being tried at most, and does
-- not get the connection.
testForcedGrantQueued :: HasTestEnv => Int -> Bool -> GrantBack -> IO ()
testForcedGrantQueued notSent lastPartWaits back =
  withAgent 1 aCfg initAgentServers testDB $ \a1 ->
    withAgent 2 agentCfg initAgentServers testDB2 $ \b -> do
      (aId, bId, d2) <- withAgent 3 aCfg initAgentServers testDB3 $ \a2 -> runRight $ do
        (aId, bId) <- makeConnection a1 b
        (d1, d2) <- makeConnection a1 a2
        confirmDevices a1 d2 a2 d1
        exchangeGreetings a1 bId b aId
        -- a message that gets no receipt, and the rows of notSent more: the snapshot is 61 bytes larger for each
        (lastId, _) <- A.sendMessage a1 bId PQEncOn SMP.noMsgFlags "no receipt"
        liftIO $ getUntil a1 $ \case ("", c, AEvt SAEConn (A.SENT mId _)) -> c == bId && mId == lastId; _ -> False
        rId <- liftIO $ untilMsg b aId "no receipt"
        ackMessage b aId rId Nothing
        liftIO $ insertDeliveredCopies a1 bId lastId notSent
        liftIO $ threadDelay 500000
        pure (aId, bId, d2)
      -- the second device is offline; the first device gives the connection to it
      size <-
        withTransaction (store $ agentEnv a1) (`exportConnSnapshot` bId) >>= \case
          Right s -> pure $ B.length $ smpEncode s
          Left e -> expectationFailure ("snapshot: " <> show e) >> pure 0
      let nParts = (size + grantPartSize - 1) `div` grantPartSize
      putStrLn $ "DIAG forced, grant queued: snapshot of " <> show size <> " bytes, " <> show nParts <> " parts"
      if lastPartWaits then nParts `shouldBe` 5 else nParts `shouldSatisfy` (> 8)
      given <- runRight $ releaseConnections a1 d2 [bId]
      given `shouldBe` [bId]
      -- the first device does not hold the connection any more, and the router refused a part: the queue is full
      timeout 60_000000 (waitEvts a1 [isLease bId False, isQuota d2]) `shouldReturn` Just ()
      waiting <- pendingParts a1 d2
      putStrLn $ "DIAG forced, grant queued: " <> show waiting <> " messages wait for the second device"
      -- the router has 4 parts, the rest waits on the first device
      waiting `shouldBe` nParts - 4
      held a1 bId False
      if lastPartWaits
        then lastPartTried a1 b aId bId
        else lastPartNotTried a1 b aId bId d2
  where
    aCfg = agentCfg {leaseFence = FenceConfig {fenceInterval = 2, fenceGrace = 0.5}}
    lastPartNotTried :: AgentClient -> AgentClient -> ConnId -> ConnId -> ConnId -> IO ()
    lastPartNotTried a1 b aId bId d2 = do
      -- the contact sends: no device holds the connection, the message waits at the router
      (mId, _) <- runRight $ A.sendMessage b aId PQEncOn SMP.noMsgFlags "while no device holds"
      getUntil b $ \case ("", c, AEvt SAEConn (A.SENT mId' _)) -> c == aId && mId' == mId; _ -> False
      t0 <- getCurrentTime
      -- the last message of the device connection to the second device: a request or a notice would come after it
      lastD2 <- withTransaction (store $ agentEnv a1) (`getLastInternalId` d2)
      case back of
        GBRequest -> runRight_ $ requestConnection a1 1 bId
        GBForce -> do
          started <- runRight $ takeConnectionForced a1 1 bId
          started `shouldBe` True
        GBDelete -> runRight_ $ deleteConnectionAsync a1 True d2
      -- the first device has the connection again while the second device is offline
      r <- timeout 30_000000 $ untilEvt a1 $ isLease bId True
      t1 <- getCurrentTime
      putStrLn $ "DIAG forced, grant queued: " <> maybe "the first device does not have the connection" (const "the first device has the connection") r <> " " <> show (diffUTCTime t1 t0) <> " after it took it, the second device offline"
      r `shouldBe` Just ()
      held a1 bId True
      -- nothing was put into the queue of the second device: no request, no notice of a takeover
      sentAfter <- sentToDeviceAfter a1 d2 lastD2
      putStrLn $ "DIAG forced, grant queued: " <> show sentAfter <> " messages to the second device after it was taken back"
      sentAfter `shouldBe` 0
      -- without a forced takeover: the keys are the keys that the contact has
      log1 <- withTransaction (store $ agentEnv a1) (`getLeaseLog` bId)
      putStrLn $ "DIAG forced, grant queued: log of the first device " <> show (map logEvent log1)
      -- check 1 (GBDelete): the grant was taken back when the device connection was deleted
      let log1Expected = [LLGranted, if back == GBDelete then LLForced else LLWithdrawn]
      unless (map logEvent log1 == log1Expected) $ expectationFailure $ "check 1: lease log of the first device " <> show (map logEvent log1)
      Just rId <- timeout 60_000000 $ untilMsg a1 bId "while no device holds"
      runRight_ $ ackMessage a1 bId rId Nothing
      sendRecv a1 bId b aId "after the grant was taken back"
      sendRecv b aId a1 bId "to the first device"
      -- no part of the grant waits for the second device any more (the part that was being tried may)
      waiting <- pendingParts a1 d2
      waiting `shouldSatisfy` (<= 1)
      withAgent 3 aCfg initAgentServers testDB3 $ \a2 -> do
        runRight_ $ subscribeAllConnections a2 False Nothing
        -- the second device reads the parts that the router has: it does not get the connection
        withAsync (drain a1) $ \_ -> do
          -- the connection that is deleted after its deliveries has no work to ask for: its deliveries are counted
          if back == GBDelete then waitNoDeliveries a1 d2 (600 :: Int) else waitNoWork a1 d2 (600 :: Int)
          threadDelay 3000000
        -- check 2 (GBDelete): the parts that waited were not delivered after the device connection was deleted
        leases2 <- runRight $ connectionLeases a2 1
        unless (isNothing $ lookup bId leases2) $ expectationFailure $ "check 2: the second device has a lease of the connection " <> show (lookup bId leases2)
        log2 <- withTransaction (store $ agentEnv a2) (`getLeaseLog` bId)
        unless (null log2) $ expectationFailure $ "check 2: lease log of the second device " <> show (map logEvent log2)
        held a1 bId True
        sendRecv a1 bId b aId "the first device still has it"
        -- the connection between the devices is gone: no new grant
        unless (back == GBDelete) $ do
          -- a new grant, with a newer epoch: the parts of the grant that was taken back do not get in its way
          runRight_ $ requestConnection a2 1 bId
          withAsync (drain a1) $ \_ ->
            timeout 120_000000 (untilEvt a2 $ isLease bId True) `shouldReturn` Just ()
          held a1 bId False
          sendRecv a2 bId b aId "from the second device"
          sendRecv b aId a2 bId "to the second device"
          log2' <- withTransaction (store $ agentEnv a2) (`getLeaseLog` bId)
          map logEvent log2' `shouldBe` [LLAccepted]
    lastPartTried :: AgentClient -> AgentClient -> ConnId -> ConnId -> IO ()
    lastPartTried a1 b aId bId = do
      started <- runRight $ takeConnectionForced a1 1 bId
      started `shouldBe` True
      -- nearly twice the wait of a takeover (4.5 s): it did not end, the grant is not taken back
      threadDelay 8000000
      held a1 bId False
      log1 <- withTransaction (store $ agentEnv a1) (`getLeaseLog` bId)
      map logEvent log1 `shouldBe` [LLGranted, LLForcing]
      withAgent 3 aCfg initAgentServers testDB3 $ \a2 -> do
        runRight_ $ subscribeAllConnections a2 False Nothing
        -- the second device gets the grant and then the notice; the first device holds after the wait
        timeout 60_000000 (untilEvt a1 $ isLease bId True) `shouldReturn` Just ()
        held a1 bId True
        held a2 bId False
        log1' <- withTransaction (store $ agentEnv a1) (`getLeaseLog` bId)
        log2 <- withTransaction (store $ agentEnv a2) (`getLeaseLog` bId)
        map logEvent log1' `shouldBe` [LLGranted, LLForcing, LLForced]
        map logEvent log2 `shouldBe` [LLAccepted, LLForcedAway]
        -- the keys are agreed again with the contact
        getUntil b $ ratchetSyncP' aId RSOk
        getUntil a1 $ ratchetSyncP' bId RSOk
        sendRecv a1 bId b aId "after the takeover"
    held :: HasCallStack => AgentClient -> ConnId -> Bool -> IO ()
    held c connId expected = do
      ConnLease {holds} <- withTransaction (store $ agentEnv c) (`getConnLease` connId)
      holds `shouldBe` expected
    -- the messages that wait to be delivered to the device
    pendingParts :: AgentClient -> ConnId -> IO Int
    pendingParts c deviceConn = do
      rows :: [(Int, Int64)] <- withTransaction (store $ agentEnv c) $ \db ->
        DB.query db "SELECT COUNT(1), COALESCE(MIN(internal_id), 0) FROM snd_message_deliveries WHERE conn_id = ? AND failed = ?" (deviceConn, 0 :: Int)
      pure $ sum $ map fst rows
    -- the messages to the device that were sent (or wait to be) after this one
    sentToDeviceAfter :: AgentClient -> ConnId -> Int64 -> IO Int
    sentToDeviceAfter c deviceConn lastId = do
      rows :: [(Int, Int64)] <- withTransaction (store $ agentEnv c) $ \db ->
        DB.query db "SELECT COUNT(1), COALESCE(MAX(internal_id), 0) FROM snd_messages WHERE conn_id = ? AND internal_id > ?" (deviceConn, lastId)
      pure $ sum $ map fst rows
    drain :: AgentClient -> IO ()
    drain c = forever $ void $ pGet' c False
    isLease :: ConnId -> Bool -> ATransmission -> Bool
    isLease conn h = \case
      ("", c, AEvt _ (LEASE h')) -> c == conn && h' == h
      _ -> False
    isQuota :: ConnId -> ATransmission -> Bool
    isQuota conn = \case
      ("", c, AEvt _ (MWARN _ (SMP _ QUOTA))) -> c == conn
      _ -> False
    -- waits for an event for each of the conditions, in any order; other events are dropped (MWARN is not)
    waitEvts :: AgentClient -> [ATransmission -> Bool] -> IO ()
    waitEvts _ [] = pure ()
    waitEvts c ps = do
      t <- pGet' c False
      let (no, rest) = break ($ t) ps
      waitEvts c $ no <> drop 1 rest
    untilEvt :: AgentClient -> (ATransmission -> Bool) -> IO ()
    untilEvt c p = pGet c >>= \t -> unless (p t) (untilEvt c p)
    getUntil :: HasCallStack => AgentClient -> (ATransmission -> Bool) -> IO ()
    getUntil c p = timeout 30_000000 (untilEvt c p) >>= maybe (expectationFailure "no matching event in 30 seconds") pure
    untilMsg :: AgentClient -> ConnId -> MsgBody -> IO AgentMsgId
    untilMsg c conn body =
      pGet c >>= \case
        ("", cId, AEvt SAEConn (Msg' rId _ body')) | cId == conn && body' == body -> pure rId
        _ -> untilMsg c conn body
    sendRecv :: HasCallStack => AgentClient -> ConnId -> AgentClient -> ConnId -> MsgBody -> IO ()
    sendRecv from fromConn to toConn body = do
      (mId, _) <- runRight $ A.sendMessage from fromConn PQEncOn SMP.noMsgFlags body
      timeout 60_000000 (untilEvt from $ \case ("", c, AEvt _ (A.SENT mId' _)) -> c == fromConn && mId' == mId; _ -> False) `shouldReturn` Just ()
      r <- timeout 60_000000 $ untilMsg to toConn body
      case r of
        Just rId -> runRight_ $ ackMessage to toConn rId Nothing
        Nothing -> expectationFailure $ "message not received: " <> show body
    -- the deliveries to the device, also of a connection that is deleted after them (E9vf7)
    waitNoDeliveries :: AgentClient -> ConnId -> Int -> IO ()
    waitNoDeliveries c deviceConn n = do
      rows :: [Only Int] <- withTransaction (store $ agentEnv c) $ \db ->
        DB.query db "SELECT COUNT(1) FROM snd_message_deliveries WHERE conn_id = ?" (Only deviceConn)
      unless (sum (map fromOnly rows) == 0) $
        if n <= 0
          then expectationFailure "check 2: the messages to the device connection that is deleted were not delivered"
          else threadDelay 100000 >> waitNoDeliveries c deviceConn (n - 1)
    waitNoWork :: AgentClient -> ConnId -> Int -> IO ()
    waitNoWork c connId n = do
      work <- runRight $ connectionHasWork c connId
      when work $
        if n <= 0
          then expectationFailure "the device connection still has messages to deliver"
          else threadDelay 100000 >> waitNoWork c connId (n - 1)

-- | E8, F6 (E9m): a forced takeover does not end while this device knows of a device that it cannot notify (a
-- connection that is prepared for a device and is neither confirmed nor deleted), or did not read what its devices
-- sent. As testForcedTakeover: the wait of the takeover is 4.5 s (interval 2 s, grace 0.5 s, clock tolerance 2 s).
testForcedTakeoverWaits :: HasTestEnv => ForcedBlock -> IO ()
testForcedTakeoverWaits block =
  withAgent 1 aCfg initAgentServers testDB $ \a1 ->
    withAgent 2 agentCfg initAgentServers testDB2 $ \b ->
      withAgent 3 aCfg initAgentServers testDB3 $ \a2 -> runRight_ $ do
        (aId, bId) <- makeConnection a1 b
        -- the id of the connection on the first device, and on the peer (makeConnection gives the id that its second
        -- agent uses first)
        (d3', d3) <- makeConnection a1 b
        (d1, d2) <- makeConnection a1 a2
        confirmDevices a1 d2 a2 d1
        exchangeGreetings a1 bId b aId
        -- the second device has the connection
        requestConnection a2 1 bId
        getUntil a1 $ \case ("", c, AEvt SAEConn (LEASE False)) -> c == bId; _ -> False
        getUntil a2 $ \case ("", c, AEvt SAEConn (LEASE True)) -> c == bId; _ -> False
        (started, unblock, ended) <- block a1 b a2 bId (d1, d2) (d3, d3')
        forgetDeviceConnection a1 d2
        True <- takeConnectionForced a1 1 bId
        getUntil a2 $ \case ("", c, AEvt SAEConn (LEASE False)) -> c == bId; _ -> False
        started
        -- twice the wait of the takeover: it did not end
        liftIO $ threadDelay 9000000
        held a1 bId False
        log1 <- liftIO $ withTransaction (store $ agentEnv a1) (`getLeaseLog` bId)
        liftIO $ map logEvent log1 `shouldBe` [LLGranted, LLForcing]
        unblock
        getUntil a1 $ \case ("", c, AEvt SAEConn (LEASE True)) -> c == bId; _ -> False
        held a1 bId True
        held a2 bId False
        ended
  where
    aCfg = agentCfg {leaseFence = FenceConfig {fenceInterval = 2, fenceGrace = 0.5}, messageRetryInterval = fastMessageRetryInterval}
    held c connId expected = do
      ConnLease {holds} <- liftIO $ withTransaction (store $ agentEnv c) (`getConnLease` connId)
      liftIO $ holds `shouldBe` expected
    getUntil :: HasCallStack => AgentClient -> (ATransmission -> Bool) -> ExceptT AgentErrorType IO ()
    getUntil c p = liftIO $ timeout 30000000 loop >>= maybe (expectationFailure "no matching event in 30 seconds") pure
      where
        loop = pGet c >>= \t -> unless (p t) loop

-- | E8, F5, condition 4 (E9f3): not delivered is not aged. The notice of a removal (LMRemoved) to a device whose
-- queue is full is not given up after the time after which the agent gives up a message to a full queue (the
-- setting quotaExceededTimeout of the device that removes: 1 s here, 7 days by default): the device that removes
-- gets no failure for it and still has it to deliver. The removed device comes back later, reads what filled its
-- queue and then the notice: it stops holding its connections before its client can send.
-- The queue of the router takes one message here, and the removed device is stopped while the notice waits.
testRemovalNoticeNotAged :: HasTestEnv => (ASrvTransport, AStoreType) -> IO ()
testRemovalNoticeNotAged (t, msType) = withSmpServerConfigOn t cfg' testPort $ \_ ->
  withAgent 1 aCfg initAgentServers testDB $ \a1 ->
    withAgent 2 agentCfg initAgentServers testDB2 $ \b -> do
      a2 <- getSMPAgentClient' 3 agentCfg initAgentServers testDB3
      -- the second device has the connection to the peer
      (bId, d1, d2) <- runRight $ do
        (aId, bId) <- makeConnection a2 b
        (d1, d2) <- makeConnection a1 a2
        confirmDevices a1 d2 a2 d1
        exchangeGreetingsSkipQCONT d1 a2 bId b aId
        pure (bId, d1, d2)
      deliveredToDevice a1 d2
      disposeAgentClient a2
      -- its queue is full, and the first device removes it
      runRight_ $ do
        (fillId, _) <- sendDeviceMessage a1 d2 SMP.noMsgFlags "fills the queue"
        liftIO $ fillMsgSent a1 d2 fillId
        sendDeviceRemoved a1 d2
      -- four times the time after which a message to a full queue fails: the notice did not fail, it waits
      failed <- timeout 4000000 $ untilEvt a1 $ \case
        ("", c, AEvt SAEConn (MERR _ _)) -> c == d2
        ("", c, AEvt SAEConn (MERRS _ _)) -> c == d2
        _ -> False
      failed `shouldBe` Nothing
      runRight (connectionHasWork a1 d2) `shouldReturn` True
      -- the removed device comes back: it reads the notice and is stopped
      withAgent 3 agentCfg initAgentServers testDB3 $ \a2' -> do
        runRight_ $ subscribeAllConnections a2' False Nothing
        removed <- timeout 30000000 $ untilEvt a2' $ \case ("", c, AEvt SAEConn (DEV_REMOVED cs)) -> c == d1 && cs == [bId]; _ -> False
        removed `shouldBe` Just ()
        runRight_ $ do
          Left (CONN NOT_HELD _) <- tryError $ A.sendMessage a2' bId PQEncOn SMP.noMsgFlags "not sent"
          ConnLease {holds} <- liftIO $ withTransaction (store $ agentEnv a2') (`getConnLease` bId)
          liftIO $ holds `shouldBe` False
        -- the router accepted the notice: the first device learns it (the removal can go on from here)
        accepted <- timeout 30000000 $ untilEvt a1 $ \case ("", c, AEvt SAEConn (A.SENT _ _)) -> c == d2; _ -> False
        accepted `shouldBe` Just ()
  where
    aCfg = agentCfg {quotaExceededTimeout = 1, messageRetryInterval = fastMessageRetryInterval}
    cfg' = updateCfg (cfgMS msType) $ \cfg_ -> cfg_ {msgQueueQuota = 1}
    untilEvt :: AgentClient -> (ATransmission -> Bool) -> IO ()
    untilEvt c p = pGet c >>= \evt -> unless (p evt) (untilEvt c p)

-- | E8, F5, condition 4 and F10 (E9f3): the notice of a forced takeover (LMForced) to a device whose queue is full
-- does not count as accepted when the time after which the agent gives up a message to a full queue has passed
-- (quotaExceededTimeout of the device that takes: 1 s here): the takeover does not end. It ends when the device
-- came back, its router accepted the notice and the notice aged (4.5 s here: interval 2 s, grace 0.5 s, clock
-- tolerance 2 s); the device has the notice then.
-- The first device does not hold the connection here as after it gave it to a device that was lost: the lease is
-- set in its store, no device holds the connection.
testForcedNoticeNotAged :: HasTestEnv => (ASrvTransport, AStoreType) -> IO ()
testForcedNoticeNotAged (t, msType) = withSmpServerConfigOn t cfg' testPort $ \_ ->
  withAgent 1 aCfg initAgentServers testDB $ \a1 ->
    withAgent 2 agentCfg initAgentServers testDB2 $ \b -> do
      a2 <- getSMPAgentClient' 3 agentCfg initAgentServers testDB3
      (bId, d2) <- runRight $ do
        (aId, bId) <- makeConnection a1 b
        (d1, d2) <- makeConnection a1 a2
        confirmDevices a1 d2 a2 d1
        exchangeGreetingsSkipQCONT d2 a1 bId b aId
        pure (bId, d2)
      deliveredToDevice a1 d2
      disposeAgentClient a2
      withTransaction (store $ agentEnv a1) $ \db -> setConnHolds db bId False
      -- the queue of the second device is full, and the first device takes the connection by force
      runRight_ $ do
        (fillId, _) <- sendDeviceMessage a1 d2 SMP.noMsgFlags "fills the queue"
        liftIO $ fillMsgSent a1 d2 fillId
        True <- takeConnectionForced a1 1 bId
        pure ()
      -- more than the time after which a message to a full queue fails and the wait of the takeover: it did not end
      ended <- timeout 9000000 $ untilEvt a1 $ leaseTrue bId
      ended `shouldBe` Nothing
      held a1 bId `shouldReturn` False
      log1 <- withTransaction (store $ agentEnv a1) (`getLeaseLog` bId)
      map logEvent log1 `shouldBe` [LLForcing]
      runRight (connectionHasWork a1 d2) `shouldReturn` True
      -- the second device comes back: its router accepts the notice, and the takeover ends when the notice aged
      t0 <- getCurrentTime
      withAgent 3 agentCfg initAgentServers testDB3 $ \a2' -> do
        runRight_ $ subscribeAllConnections a2' False Nothing
        ended' <- timeout 30000000 $ untilEvt a1 $ leaseTrue bId
        ended' `shouldBe` Just ()
        t1 <- getCurrentTime
        diffUTCTime t1 t0 >= 4.5 `shouldBe` True
        held a1 bId `shouldReturn` True
        -- the second device read the notice: it keeps the epoch of the takeover for the connection that it does not have
        ConnLease {epoch = e} <- withTransaction (store $ agentEnv a1) (`getConnLease` bId)
        withTransaction (store $ agentEnv a2') (\db -> getLeaseNotice db 1 bId) `shouldReturn` e
  where
    aCfg = agentCfg {leaseFence = FenceConfig {fenceInterval = 2, fenceGrace = 0.5}, quotaExceededTimeout = 1, messageRetryInterval = fastMessageRetryInterval}
    cfg' = updateCfg (cfgMS msType) $ \cfg_ -> cfg_ {msgQueueQuota = 1}
    leaseTrue :: ConnId -> ATransmission -> Bool
    leaseTrue connId = \case ("", c, AEvt SAEConn (LEASE True)) -> c == connId; _ -> False
    held :: AgentClient -> ConnId -> IO Bool
    held c connId = (\ConnLease {holds} -> holds) <$> withTransaction (store $ agentEnv c) (`getConnLease` connId)
    untilEvt :: AgentClient -> (ATransmission -> Bool) -> IO ()
    untilEvt c p = pGet c >>= \evt -> unless (p evt) (untilEvt c p)

-- | The second device stops with a full queue (the router's queue takes one message), and the first device, which
-- does not hold the connection to the peer (the lease is set in its store), takes it by force: the notice of the
-- takeover waits in the queue of the first device. Returns the connection and the connection to the second device.
forcedNoticeWaits :: HasTestEnv => AgentClient -> AgentClient -> IO (ConnId, ConnId)
forcedNoticeWaits a1 b = do
  a2 <- getSMPAgentClient' 3 agentCfg initAgentServers testDB3
  (bId, d2) <- runRight $ do
    (aId, bId) <- makeConnection a1 b
    (d1, d2) <- makeConnection a1 a2
    confirmDevices a1 d2 a2 d1
    exchangeGreetings a1 bId b aId
    pure (bId, d2)
  deliveredToDevice a1 d2
  disposeAgentClient a2
  withTransaction (store $ agentEnv a1) $ \db -> setConnHolds db bId False
  runRight_ $ do
    (fillId, _) <- sendDeviceMessage a1 d2 SMP.noMsgFlags "fills the queue"
    liftIO $ fillMsgSent a1 d2 fillId
    True <- takeConnectionForced a1 1 bId
    pure ()
  threadDelay 1500000
  connSndDeliveries a1 d2 `shouldReturn` 1
  pure (bId, d2)

-- | Before the second device stops in the tests of a full queue (E9f3): the first device delivered what it had for
-- it, and the device read it. The router's queue takes one message there, so a message of the setup can meet the
-- full queue: it is delivered when the device read the queue and sent QCONT, which can take longer than the setup
-- under load. Then the message that fills the queue would meet a queue that is still full. Waits at most 10 seconds
-- for the deliveries (the test goes on then, and fails in fillMsgSent if the queue stayed full).
deliveredToDevice :: AgentClient -> ConnId -> IO ()
deliveredToDevice c deviceConnId = do
  threadDelay 500000
  void $ timeout 10000000 loop
  threadDelay 500000
  where
    loop = do
      hasWork <- runRight $ connectionHasWork c deviceConnId
      when hasWork $ threadDelay 100000 >> loop

-- | The SENT of the message that fills the queue of a device that stopped (E9f3), within 30 seconds. Skipped before
-- it: a QCONT of the device connection and the SENT of an earlier message to the device (a message of the setup that
-- met the full queue, delivered when the device read it), and the events of other connections. Any other event of
-- the device connection (a MERR of the fill message) fails the test.
fillMsgSent :: HasCallStack => AgentClient -> ConnId -> AgentMsgId -> IO ()
fillMsgSent c deviceConnId fillId =
  timeout 30000000 loop >>= maybe (expectationFailure "no SENT of the message that fills the queue in 30 seconds") pure
  where
    loop =
      pGet c >>= \case
        ("", connId, AEvt SAEConn (A.SENT mId _))
          | connId == deviceConnId && mId == fillId -> pure ()
          | connId == deviceConnId && mId < fillId -> loop
        ("", connId, AEvt SAEConn QCONT) | connId == deviceConnId -> loop
        (_, connId, _) | connId /= deviceConnId -> loop
        evt -> expectationFailure $ "unexpected event before the SENT of the message that fills the queue: " <> show evt

-- | As exchangeGreetings, and a QCONT of the device connection on the sender's side is skipped: a setup message to the
-- device that met its full queue (msgQueueQuota = 1) can be continued after confirmDevices returned (b29, seed
-- 810016542, in testForcedNoticeNotAged), the same as confirmDevices skips since a77ba892. A QCONT of another
-- connection, and any other event, still fails.
exchangeGreetingsSkipQCONT :: HasCallStack => ConnId -> AgentClient -> ConnId -> AgentClient -> ConnId -> ExceptT AgentErrorType IO ()
exchangeGreetingsSkipQCONT deviceConnId alice bobId bob aliceId = do
  msgId1 <- A.sendMessage alice bobId PQEncOn SMP.noMsgFlags "hello"
  liftIO $ msgId1 `shouldBe` (2, PQEncOn)
  getAlice =##> \case ("", c, A.SENT mId _) -> c == bobId && mId == 2; _ -> False
  get bob =##> \case ("", c, Msg' mId pq "hello") -> c == aliceId && mId == 2 && pq == PQEncOn; _ -> False
  ackMessage bob aliceId 2 Nothing
  msgId2 <- A.sendMessage bob aliceId PQEncOn SMP.noMsgFlags "hello too"
  liftIO $ msgId2 `shouldBe` (3, PQEncOn)
  get bob =##> \case ("", c, A.SENT mId _) -> c == aliceId && mId == 3; _ -> False
  getAlice =##> \case ("", c, Msg' mId pq "hello too") -> c == bobId && mId == 3 && pq == PQEncOn; _ -> False
  ackMessage alice bobId 3 Nothing
  where
    getAlice =
      get alice >>= \case
        ("", connId, QCONT) | connId == deviceConnId -> getAlice
        t -> pure t

-- the number of the deliveries of the connection that are recorded (waiting or failed)
connSndDeliveries :: AgentClient -> ConnId -> IO Int
connSndDeliveries c connId = do
  rows :: [(Int64, Int64)] <- withTransaction (store $ agentEnv c) $ \db -> DB.query db "SELECT internal_id, snd_queue_id FROM snd_message_deliveries WHERE conn_id = ? AND internal_id > ?" (connId, 0 :: Int64)
  pure $ length rows

-- | E8, F11, Q3 (E9f3): a forced takeover that is started again with the agent uses the notice that waits in the
-- queue of a device, it does not add one for each restart. But not a notice that was put into the queue before the
-- device confirmed this one: its router can have accepted it already, the device dropped it then, and would drop
-- the same message as a duplicate. The time of the confirmation is set in the store here (after the notice).
testForcedNoticeReuse :: HasTestEnv => (ASrvTransport, AStoreType) -> IO ()
testForcedNoticeReuse (t, msType) = withSmpServerConfigOn t cfg' testPort $ \_ ->
  withAgent 2 agentCfg initAgentServers testDB2 $ \b -> do
    a1 <- getSMPAgentClient' 1 aCfg initAgentServers testDB
    (_, d2) <- forcedNoticeWaits a1 b
    disposeAgentClient a1
    -- the agent starts again: the takeover goes on with the notice that waits
    a1' <- getSMPAgentClient' 1 aCfg initAgentServers testDB
    runRight_ $ subscribeAllConnections a1' False Nothing >> resumeLeaseGrants a1'
    threadDelay 2000000
    connSndDeliveries a1' d2 `shouldReturn` 1
    -- as if the second device confirmed the first one after the notice was put into the queue
    withTransaction (store $ agentEnv a1') $ \db -> DB.execute db "UPDATE device_conns SET peer_confirmed_msg_id = ? WHERE conn_id = ?" (1000000 :: Int64, d2)
    disposeAgentClient a1'
    a1'' <- getSMPAgentClient' 1 aCfg initAgentServers testDB
    runRight_ $ subscribeAllConnections a1'' False Nothing >> resumeLeaseGrants a1''
    threadDelay 2000000
    connSndDeliveries a1'' d2 `shouldReturn` 2
    disposeAgentClient a1''
  where
    aCfg = agentCfg {leaseFence = FenceConfig {fenceInterval = 2, fenceGrace = 0.5}, messageRetryInterval = fastMessageRetryInterval}
    cfg' = updateCfg (cfgMS msType) $ \cfg_ -> cfg_ {msgQueueQuota = 1}

-- | E8, F11, Q4 (E9f3): a device that leaves the profile cancels its forced takeovers (abandonConnections), and the
-- notices of these takeovers that no router accepted are deleted: they do not expire, and the device that they were
-- for would get them when it comes back, for a takeover that never ended. Here it comes back and gets none.
testForcedNoticeCancelled :: HasTestEnv => (ASrvTransport, AStoreType) -> IO ()
testForcedNoticeCancelled (t, msType) = withSmpServerConfigOn t cfg' testPort $ \_ ->
  withAgent 1 aCfg initAgentServers testDB $ \a1 ->
    withAgent 2 agentCfg initAgentServers testDB2 $ \b -> do
      (bId, d2) <- forcedNoticeWaits a1 b
      gone <- runRight $ abandonConnections a1 1 []
      gone `shouldBe` [bId]
      connSndDeliveries a1 d2 `shouldReturn` 0
      -- the delivery that was trying the notice stops
      threadDelay 2000000
      withAgent 3 agentCfg initAgentServers testDB3 $ \a2' -> do
        runRight_ $ subscribeAllConnections a2' False Nothing
        -- it reads what filled its queue, and nothing comes after it
        filled <- timeout 30000000 $ untilEvt a2' $ \case ("", _, AEvt SAEConn (Msg' _ _ "fills the queue")) -> True; _ -> False
        filled `shouldBe` Just ()
        threadDelay 3000000
        withTransaction (store $ agentEnv a2') (\db -> getLeaseNotice db 1 bId) `shouldReturn` noEpoch
  where
    aCfg = agentCfg {leaseFence = FenceConfig {fenceInterval = 2, fenceGrace = 0.5}, messageRetryInterval = fastMessageRetryInterval}
    cfg' = updateCfg (cfgMS msType) $ \cfg_ -> cfg_ {msgQueueQuota = 1}
    untilEvt :: AgentClient -> (ATransmission -> Bool) -> IO ()
    untilEvt c p = pGet c >>= \evt -> unless (p evt) (untilEvt c p)

-- | E8, F16, 2 (E9f3): the older rotation of the queues (QKEY, QUSE, QTEST: agent version 7) is refused on a
-- connection to another device of the user. A lease message that is sent during it goes to the old queue only, and it
-- is lost or comes after later messages of the device. The device that would start it refuses (both commands), and the
-- device that would send to the new queue refuses the QADD of a peer that started it anyway: here the second agent has
-- the connection as a device connection, the first one does not, and the first one starts the rotation.
testDeviceRotationV7 :: HasTestEnv => IO ()
testDeviceRotationV7 = withAgentClientsCfgServers2 agentCfgV7 agentCfgV7 initAgentServers $ \a b -> runRight_ $ do
  (aId, bId) <- makeConnection a b
  -- the first agent gets the confirmation of the second one as a message (as in testDeviceMessages)
  setDeviceConnection b aId
  get b ##> ("", aId, SENT 2)
  receiveMsg a bId 2 "LK"
  Left (A.CMD PROHIBITED _) <- tryError $ switchConnectionAsync b "" aId
  Left (A.CMD PROHIBITED _) <- tryError $ switchConnection b NRMInteractive aId
  stats <- switchConnectionAsync a "" bId
  liftIO $ rcvSwchStatuses' stats `shouldMatchList` [Just RSSwitchStarted]
  phaseRcv a bId SPStarted [Just RSSendingQADD, Nothing]
  get b =##> \case
    ("", c, ERR AGENT {agentErr = A_QUEUE {queueErr = "QADD: a connection to a device rotates only with agent version 8"}}) -> c == aId
    _ -> False

-- | E8, F16, 2 (E9f3): the lease fence of a device covers every receive queue of its device connections, the old one
-- too during a rotation. A message that the router of the old queue accepted before the rotation is in that queue only
-- (it can be a notice of a forced takeover), so the old queue is not given up while its router cannot be reached, as
-- it is on other connections (testFastSwitchDeadOldServer): the first device's old queue is on the first router, which
-- stops; the rotation completes over the second router, and the old queue stays. When the first router is back, the
-- old queue is read and removed.
testDeviceSwitchDeadOldServer :: HasTestEnv => (ASrvTransport, AStoreType) -> IO ()
testDeviceSwitchDeadOldServer ps@(t, ASType qsType _) = do
  let bServers = initAgentServers {smp = userServers [testSMPServer2]}
  withSmpServerConfigOn t (cfgS2QS qsType) testPort2 $ \_ ->
    withAgent 1 aCfg initAgentServers testDB $ \a ->
      withAgent 2 agentCfg bServers testDB2 $ \b -> do
        (aId, bId) <- withSmpServerStoreLogOn ps testPort $ \_ -> runRight $ do
          (aId, bId) <- makeConnection a b
          confirmDevices a bId b aId
          -- the new queue is made on the second router
          liftIO $ setProtocolServers a 1 [noAuthSrvCfg testSMPServer2]
          pure (aId, bId)
        nGet a =##> \case ("", "", DOWN _ cs) -> bId `elem` cs; _ -> False
        runRight_ $ do
          _ <- switchConnectionAsync a "" bId
          waitRcvStatuses a bId [Nothing, Just RSSendingQADD]
          -- The cleanup gives an ended queue up after 3 rounds here (a round takes about 0.15 s): it does not.
          -- E8, F18, Q2 (E9f3): the new queue is not read while the old one is not finished (QEND was not read on it):
          -- its confirmation and QEND stay at the router. The other device keeps the old queue until QEND was sent
          -- to it (it sent QEND to the new queue at once).
          replicateM_ 25 $ do
            liftIO $ threadDelay 200000
            stats <- getConnectionServers a bId
            liftIO $ rcvSwchStatuses' stats `shouldMatchList` [Nothing, Just RSSendingQADD]
            bStats <- getConnectionServers b aId
            liftIO $ length (sndSwchStatuses' bStats) `shouldBe` 2
        -- the first router is back: the old queue is subscribed, read out and removed, and then the new one is read
        withSmpServerStoreLogOn ps testPort $ \_ -> runRight_ $ do
          drainSwitchCompleted a bId QDRcv
          waitOneRcvQueue a bId
          waitOneSndQueue b aId
  where
    aCfg = agentCfg {initialCleanupDelay = 10000, cleanupInterval = 10000, cleanupStepInterval = 10000, deleteErrorCount = 3}
    waitRcvStatuses c connId statuses = go (100 :: Int)
      where
        go n = do
          ss <- rcvSwchStatuses' <$> getConnectionServers c connId
          case () of
            _
              | sortOn show ss == sortOn show statuses -> pure ()
              | n > 0 -> liftIO (threadDelay 100000) >> go (n - 1)
              | otherwise -> liftIO $ expectationFailure $ "receive queue statuses: " <> show ss
    waitOneSndQueue c connId = go (300 :: Int)
      where
        go n = do
          ss <- sndSwchStatuses' <$> getConnectionServers c connId
          case () of
            _
              | length ss == 1 -> pure ()
              | n > 0 -> liftIO (threadDelay 100000) >> go (n - 1)
              | otherwise -> liftIO $ expectationFailure $ "old send queue was not deleted: " <> show ss

-- | When the notice of a forced takeover is given, relative to the rotation of the queue of the device connection that
-- it goes to (E9f).
data RotNotice
  = -- | before the device that takes processes QADD: the notice waits for the old queue, and is copied to the new one
    RNBeforeQAdd
  | -- | after it processed QADD and secured the new queue: the notice goes to the new queue only
    RNAfterQAdd
  deriving (Eq, Show)

-- | E9f (task 222): a forced takeover while the device that holds the connection rotates the queue on which it gets the
-- messages of the device that takes (the rotation of agent version 8: the sender secures the new queue). The holder's
-- old queue is on the first router, which stops; the new queue and everything else are on the second router. The
-- notice must not be lost in the rotation, and the holder must not write while it has not read it:
-- - the device that takes counts the notice only when every copy was accepted (the copy in the old queue too: its
--   delivery is removed only with the old queue, after QEND was sent to it, AM_QEND_);
-- - the holder reads the new queue only after the old one is finished (QEND read on it: holdForOldQueue), and its
--   fence is closed while a queue of the device connection is not subscribed or has a message that it holds.
-- RNBeforeQAdd: the notice waits for the old queue's router, and the takeover does not end until it comes back.
-- RNAfterQAdd: the notice is in the new queue only, the takeover ends while the old router is down, and the holder
-- stays fenced until it has read the old queue to its end and then the notice.
testForcedOnDeviceRotation :: HasTestEnv => RotNotice -> (ASrvTransport, AStoreType) -> IO ()
testForcedOnDeviceRotation rn ps@(t, ASType qsType _) = do
  let servers2 = initAgentServers {smp = userServers [testSMPServer2]}
  withSmpServerConfigOn t (cfgS2QS qsType) testPort2 $ \_ ->
    withAgent 1 aCfgE servers2 testDB $ \a1 ->
      withAgent 2 agentCfg servers2 testDB2 $ \b ->
        withAgent 3 aCfgE initAgentServers testDB3 $ \a2 -> do
          -- the receive queue of the second device on the device connection (d1) is on the first router
          (aId, bId, d1, d2) <- withSmpServerStoreLogOn ps testPort $ \_ -> runRight $ do
            (aId, bId) <- makeConnection a1 b
            (d1, d2) <- makeConnection a1 a2
            confirmDevices a1 d2 a2 d1
            exchangeGreetings a1 bId b aId
            -- the second device has the connection
            requestConnection a2 1 bId
            getUntil a1 $ leaseEvt bId False
            getUntil a2 $ leaseEvt bId True
            -- its new queue is made on the second router
            liftIO $ setProtocolServers a2 1 [noAuthSrvCfg testSMPServer2]
            liftIO $ deliveredToDevice a1 d2
            pure (aId, bId, d1, d2)
          rotEvents a1 $ \ev1 -> rotEvents b $ \evb -> rotEvents a2 $ \ev2 -> runRight_ $ do
            -- check 1: the first router is down for the second device
            waitIn 30 "check 1: the router of the old queue of the second device is not down" ev2 $ \case
              ("", "", AEvt SAENone (DOWN _ cs)) -> d1 `elem` cs
              _ -> False
            -- the holder writes to the peer: its fence is closed (its old queue is not subscribed), the message waits
            void $ A.sendMessage a2 bId PQEncOn SMP.noMsgFlags "from the fenced holder"
            when (rn == RNAfterQAdd) $ startRotation a2 d1 ev1 d2
            -- the user forgets the second device on the first one, which takes the connection by force
            forgetDeviceConnection a1 d2
            True <- takeConnectionForced a1 1 bId
            case rn of
              RNBeforeQAdd -> do
                -- check 2: the notice waits for the old queue
                untilDeliveries "check 2: the notice does not wait for the old queue" a1 d2 1
                startRotation a2 d1 ev1 d2
                -- check 4: the copy of the notice in the new queue was accepted, the one in the old queue waits: the
                -- takeover does not end (more than its wait after the notices were accepted, 6.5 s here)
                liftIO $ threadDelay 12000000
                evs1 <- readTVarIO ev1
                checkEq "check 4: the takeover ended while its notice waited for the old queue" (rotLeases bId evs1) []
              RNAfterQAdd ->
                -- check 4: the notice is in the new queue only, its router accepted it: the takeover ends
                waitIn 30 "check 4: the takeover did not end" ev1 (leaseEvt bId True) >> liftIO (threadDelay 2000000)
            -- check 5: the peer got nothing from the holder, whose fence is closed
            evsb <- readTVarIO evb
            checkEq "check 5: the peer got the message of the fenced holder" (any (peerMsg aId "from the fenced holder") evsb) False
            -- check 6: the holder did not read the notice in the new queue before the old queue is finished: it holds
            -- (fenced) and did not stop
            evs2 <- readTVarIO ev2
            checkEq "check 6: the holder read the new queue before the old one was finished" (rotLeases bId evs2) []
            holdsOn "check 6, the holder holds" bId [(a2, True)]
            -- check 6b: the device that takes keeps its old send queue while QEND waits for the old router (it removes
            -- it only when QEND was sent to it, AM_QEND_)
            ss1 <- sndSwchStatuses' <$> getConnectionServers a1 d2
            checkEq "check 6b: the old send queue of the device that takes" (sortOn show ss1) (sortOn show [Nothing, Just SSSendingQEND])
            -- the first router is back
            liftIO $ withSmpServerStoreLogOn ps testPort $ \_ -> runRight_ $ do
              -- check 7: the holder reads the old queue to its end, then the new one, and stops at the notice
              waitIn 60 "check 7: the holder did not stop" ev2 $ leaseEvt bId False
              -- check 8: the device that takes holds (RNBeforeQAdd: when the old queue's copy was accepted and aged)
              waitIn 30 "check 8: the device that takes does not hold" ev1 $ leaseEvt bId True
              -- check 9: the rotation completed on both devices
              waitOneRcvQueue a2 d1
              oneSndQueue "check 9: the old send queue of the device that takes was not removed" a1 d2
              -- check 10: the device that takes agreed new keys with the peer and sends
              waitIn 30 "check 10: the peer did not agree the keys" evb $ ratchetSyncP' aId RSOk
              waitIn 30 "check 10: the device that takes did not agree the keys" ev1 $ ratchetSyncP' bId RSOk
              (mId, _) <- A.sendMessage a1 bId PQEncOn SMP.noMsgFlags "after the takeover"
              waitIn 30 "check 10: the device that takes did not send" ev1 $ \case
                ("", c, AEvt SAEConn (A.SENT m _)) -> c == bId && m == mId
                _ -> False
              waitIn 30 "check 10: the peer did not get the message" evb $ peerMsg aId "after the takeover"
              liftIO $ threadDelay 1000000
              -- check 11: the peer never got the message of the holder
              evsb' <- readTVarIO evb
              checkEq "check 11: the peer got the message of the fenced holder" (any (peerMsg aId "from the fenced holder") evsb') False
              -- check 12: one holder
              holdsOn "check 12" bId [(a1, True), (a2, False)]
              lg1 <- liftIO $ withTransaction (store $ agentEnv a1) (`getLeaseLog` bId)
              lg2 <- liftIO $ withTransaction (store $ agentEnv a2) (`getLeaseLog` bId)
              checkEq "check 12, the lease log of the device that takes" (map logEvent lg1) [LLGranted, LLForcing, LLForced]
              -- the holder's log: the grant, then only the refusals of its fence (at least one: it tried to write
              -- while fenced), then the takeover, then only refusals of its fence again (a write tried after it was
              -- forced away is refused too)
              let holderLog = map logEvent lg2
                  fenceRefusal = \case LLRefused why -> "send fence" `T.isPrefixOf` why; _ -> False
                  (whileFenced, fromForced) = break (== LLForcedAway) $ drop 1 holderLog
                  holderLogOk =
                    take 1 holderLog == [LLAccepted]
                      && not (null whileFenced)
                      && all fenceRefusal whileFenced
                      && take 1 fromForced == [LLForcedAway]
                      && all fenceRefusal (drop 1 fromForced)
              unless holderLogOk $ liftIO $ expectationFailure $ "check 12, the lease log of the holder: " <> show holderLog
  where
    -- the next event that matches, within 30 seconds; the others are skipped (the setup, before the events are collected)
    getUntil :: HasCallStack => AgentClient -> (ATransmission -> Bool) -> ExceptT AgentErrorType IO ()
    getUntil c p = liftIO $ timeout 30000000 loop >>= maybe (expectationFailure "setup: no matching event in 30 seconds") pure
      where
        loop = pGet c >>= \e -> unless (p e) loop
    -- the events of the agent, collected in a thread (tbqSize = 4)
    rotEvents :: AgentClient -> (TVar [ATransmission] -> IO a) -> IO a
    rotEvents c action = do
      ev <- newTVarIO ([] :: [ATransmission])
      withAsync (forever (pGet c >>= \e -> atomically $ modifyTVar' ev (<> [e])) :: IO ()) $ \_ -> action ev
    waitIn :: Int -> String -> TVar [ATransmission] -> (ATransmission -> Bool) -> ExceptT AgentErrorType IO ()
    waitIn secs check ev p =
      liftIO $ timeout (secs * 1000000) (atomically $ readTVar ev >>= checkSTM . any p) >>= \case
        Just () -> pure ()
        Nothing -> readTVarIO ev >>= \es -> expectationFailure $ check <> " in " <> show secs <> " seconds; events: " <> show es
    rotLeases :: ConnId -> [ATransmission] -> [Bool]
    rotLeases connId es = [h | Just h <- map leaseOf es]
      where
        leaseOf :: ATransmission -> Maybe Bool
        leaseOf = \case
          ("", c, AEvt SAEConn (LEASE held)) | c == connId -> Just held
          _ -> Nothing
    peerMsg :: ConnId -> MsgBody -> ATransmission -> Bool
    peerMsg connId body = \case
      ("", c, AEvt SAEConn (Msg' _ _ body')) -> c == connId && body' == body
      _ -> False
    -- check 3: the holder starts the rotation of its queue of the device connection (QADD), and the device that takes
    -- processes QADD and secures the new queue; its old queue waits for QEND (the first router is down)
    startRotation :: AgentClient -> ConnId -> TVar [ATransmission] -> ConnId -> ExceptT AgentErrorType IO ()
    startRotation holder holderConnId takerEv takerConnId = do
      _ <- switchConnectionAsync holder "" holderConnId
      waitIn 30 "check 3: the device that takes did not secure the new queue" takerEv $ \case
        ("", c, AEvt SAEConn (SWITCH QDSnd SPSecured _)) -> c == takerConnId
        _ -> False
    -- the number of the deliveries of the connection, within 10 seconds
    untilDeliveries :: String -> AgentClient -> ConnId -> Int -> ExceptT AgentErrorType IO ()
    untilDeliveries check c connId n = liftIO $ loop (100 :: Int)
      where
        loop k = do
          ds <- connSndDeliveries c connId
          case () of
            _
              | ds == n -> pure ()
              | k > 0 -> threadDelay 100000 >> loop (k - 1)
              | otherwise -> expectationFailure $ check <> ": " <> show ds <> " deliveries"
    oneSndQueue :: String -> AgentClient -> ConnId -> ExceptT AgentErrorType IO ()
    oneSndQueue check c connId = go (300 :: Int)
      where
        go k = do
          ss <- sndSwchStatuses' <$> getConnectionServers c connId
          case () of
            _
              | length ss == 1 -> pure ()
              | k > 0 -> liftIO (threadDelay 100000) >> go (k - 1)
              | otherwise -> liftIO $ expectationFailure $ check <> ": " <> show ss

-- E8, F18, Q1 (E9f3): a message of the other device that could not be decrypted here can have been a notice of a
-- forced takeover. The holder does not send on its leased connections until the other device sent what it knows of
-- the leases again and then its end (LMStateEnd; here the other device confirms this one again, which sends them
-- too, after the end and before the confirmation: two messages). The message that cannot be decrypted is not made
-- here: the test records the loss as the agent does at A_CRYPTO (markDeviceRcvLost).
testDeviceRcvLost :: HasTestEnv => IO ()
testDeviceRcvLost = withAgentClients3 $ \a1 b a2 -> runRight_ $ do
  (aId, bId) <- makeConnection a1 b
  (d1, d2) <- makeConnection a1 a2
  confirmDevices a1 d2 a2 d1
  exchangeGreetings a1 bId b aId
  liftIO $ withTransaction (store $ agentEnv a1) $ \db -> setDeviceRcvLost db d2 True
  (mId, _) <- A.sendMessage a1 bId PQEncOn SMP.noMsgFlags "held back"
  liftIO $ threadDelay 1500000
  liftIO $ noMessages b "the holder that lost a message of a device must not send"
  setDeviceConnection a2 d1
  get a2 =##> \case ("", c, A.SENT _ _) -> c == d1; _ -> False
  get a2 =##> \case ("", c, A.SENT _ _) -> c == d1; _ -> False
  get a1 =##> \case ("", c, A.SENT m _) -> c == bId && m == mId; _ -> False
  get b =##> \case ("", c, Msg' _ _ "held back") -> c == aId; _ -> False

-- E8, F19, (i) (E9f3): an older build of the fork sends its confirmation without the leases that it knows before it
-- (and sends nothing at a resync). Such a confirmation does not end the loss of a message of that device: the holder
-- still does not send. The end of the leases (LMStateEnd) does. Both are sent here by the client as raw lease
-- messages, as an older build would send the first one.
testDeviceRcvLostOldConfirm :: HasTestEnv => IO ()
testDeviceRcvLostOldConfirm = withAgentClients3 $ \a1 b a2 -> runRight_ $ do
  (aId, bId) <- makeConnection a1 b
  (d1, d2) <- makeConnection a1 a2
  confirmDevices a1 d2 a2 d1
  exchangeGreetings a1 bId b aId
  liftIO $ withTransaction (store $ agentEnv a1) $ \db -> setDeviceRcvLost db d2 True
  _ <- A.sendMessage a2 d1 PQEncOn SMP.noMsgFlags $ smpEncode $ DMLease LMConfirmed
  get a2 =##> \case ("", c, A.SENT _ _) -> c == d1; _ -> False
  (mId, _) <- A.sendMessage a1 bId PQEncOn SMP.noMsgFlags "held back"
  liftIO $ threadDelay 1500000
  liftIO $ noMessages b "a confirmation without the leases of the device must not end the loss"
  -- E8, F20, Q1: the agent does not send a request with an empty ID, which the other device reads as LMStateEnd
  Left (A.CMD PROHIBITED _) <- tryError $ requestConnection a2 1 ""
  liftIO $ threadDelay 1500000
  liftIO $ noMessages b "a request with an empty ID must not end the loss"
  _ <- A.sendMessage a2 d1 PQEncOn SMP.noMsgFlags $ smpEncode $ DMLease LMStateEnd
  get a2 =##> \case ("", c, A.SENT _ _) -> c == d1; _ -> False
  get a1 =##> \case ("", c, A.SENT m _) -> c == bId && m == mId; _ -> False
  get b =##> \case ("", c, Msg' _ _ "held back") -> c == aId; _ -> False

-- E8, F22, Q2 (a) (E9f3): after this device forgot a device (it was removed or lost), it does not take a grant from it:
-- the chat takes such conversations by force instead (takeForgotten). Here the second device has the connection and
-- gives it back after the first one forgot it, which it does not know: the first device does not hold it.
data RestoreCase = RestoredEarlierRun | RestoredImported | RestoredUndetected
  deriving (Eq, Show)

-- | R-RESTORE (E9vf10; E8, followups §11.1, LeaseXR mode "quar" vs "drop"). The first device holds the connection, and a
-- message to the peer waits in its outbox; the agent stops and its database is copied (the backup). It starts again,
-- sends the message, and gives the connection to the second device by a cooperative grant (epoch 1: the first grant of the connection): that changes
-- epochs, not forced chains, so what the second device sends back after a restore does not show it. Then the backup is
-- put back and the first device starts on it:
-- - RestoredEarlierRun: the database file only. Its ID is the ID of the first run, and the identity file has the ID
--   of the second run: detected;
-- - RestoredImported: the database and the identity file of the backup (a copy of the whole directory), and the chat's
--   mark of an import (markLeaseStoreRestored): detected by the mark;
-- - RestoredUndetected: as RestoredImported without the mark: not detected (R-CONFIRM, a draft, is for this case).
-- On a detected restore the first device must not act as holder: it holds nothing, its outbox is empty, it asks for no
-- connection and takes none by force until the second device sent its leases again after new keys were agreed, and then
-- it gets the connection back by a request.
testRestoredDropsLeases :: HasTestEnv => RestoreCase -> IO ()
testRestoredDropsLeases rc =
  withAgent 2 aCfg initAgentServers testDB2 $ \b ->
    withAgent 3 aCfg initAgentServers testDB3 $ \a2 -> do
      -- the first run of the first device: the setup, and a message that waits (the fence is closed)
      (aId, bId, d2, heldId) <- withAgent 1 aCfg initAgentServers testDB $ \a1 -> do
        (aId, bId, d2) <- runRight $ do
          (aId, bId) <- makeConnection a1 b
          (d1, d2) <- makeConnection a1 a2
          confirmDevices a1 d2 a2 d1
          exchangeGreetings a1 bId b aId
          pure (aId, bId, d2)
        withEvents a1 $ \_ -> withEvents a2 $ \_ -> withEvents b $ \_ -> do
          withTransaction (store $ agentEnv a1) $ \db -> setDeviceRcvLost db d2 True
          (heldId, _) <- runRight $ A.sendMessage a1 bId PQEncOn SMP.noMsgFlags "held back"
          threadDelay 500000
          pending <- withTransaction (store $ agentEnv a1) (`getPendingSndMsgs` bId)
          unless (map fst pending == [heldId]) $ expectationFailure $ "setup: the message does not wait: " <> show pending
          pure (aId, bId, d2, heldId)
      -- the backup
      copyFile testDB (testDB <> ".bak")
      copyFile idFile (idFile <> ".bak")
      -- the second run: the message is sent, and the connection is given to the second device
      withAgent 1 aCfg initAgentServers testDB $ \a1 ->
        withEvents a1 $ \_ -> withEvents a2 $ \ev2 -> withEvents b $ \evb -> do
          withTransaction (store $ agentEnv a1) $ \db -> setDeviceRcvLost db d2 False
          runRight_ $ subscribeAllConnections a1 False Nothing
          waitEvt "setup: the peer did not get the message that waited" evb $ isMsg aId "held back"
          ackLast b evb aId "held back"
          askUntilLease a2 ev2 bId "setup: the second device did not get the connection" (6 :: Int)
          sendTo a2 ev2 bId b evb aId "from the second device" "setup"
          ConnLease {epoch = epochA2} <- withTransaction (store $ agentEnv a2) (`getConnLease` bId)
          unless (epochN epochA2 == 1) $ expectationFailure $ "setup: not a cooperative grant at epoch 1: " <> show epochA2
      -- the restore
      renameFile (testDB <> ".bak") testDB
      if rc == RestoredEarlierRun then removeFile (idFile <> ".bak") else renameFile (idFile <> ".bak") idFile
      when (rc == RestoredImported) $ markLeaseStoreRestored testDB
      withAgent 1 aCfg initAgentServers testDB $ \a1 ->
        withEvents a1 $ \ev1 -> withEvents a2 $ \ev2 -> withEvents b $ \evb -> do
          ConnLease {holds} <- withTransaction (store $ agentEnv a1) (`getConnLease` bId)
          log1 <- map logEvent <$> withTransaction (store $ agentEnv a1) (`getLeaseLog` bId)
          if rc == RestoredUndetected
            then do
              -- check 1 (the named limit): not detected, the restored database holds the connection as in the backup
              unless (holds && LLRestored `notElem` log1) $ expectationFailure $ "check 1: the restore was detected without the mark: holds " <> show holds <> ", log " <> show log1
            else do
              -- check 1: the restored database holds nothing: the lease was dropped at the start (the key check: a
              -- cooperative grant was made after the backup, and the restored device must not act as holder)
              unless (not holds && lastMay log1 == Just LLRestored) $ expectationFailure $ "check 1: the restored database still holds the connection: holds " <> show holds <> ", log " <> show log1
              -- check 2: its outbox was cleared before any delivery worker started
              pending <- withTransaction (store $ agentEnv a1) (`getPendingSndMsgs` bId)
              unless (null pending) $ expectationFailure $ "check 2: the outbox of the restored database was not cleared: " <> show pending
              -- check 3: the client is told: LEASE False, and MERR for the message that was dropped
              waitEvt "check 3: no LEASE False after the restore" ev1 $ isLease bId False
              waitEvt "check 3: no MERR for the message dropped from the outbox" ev1 $ \case
                ("", c, AEvt SAEConn (MERR m _)) -> c == bId && m == heldId
                _ -> False
              -- check 4: it does not send
              r4 <- runExceptT $ A.sendMessage a1 bId PQEncOn SMP.noMsgFlags "not sent"
              case r4 of
                Left (CONN NOT_HELD _) -> pure ()
                r -> expectationFailure $ "check 4: the restored device sent: " <> show r
              -- check 5: the quarantine: no request and no forced takeover, refused as such (the device connection
              -- is also in the agreement of new keys now, which refuses a send to it for another reason)
              r5a <- runExceptT $ requestConnection a1 1 bId
              r5b <- runExceptT $ takeConnectionForced a1 1 bId
              case (r5a, r5b) of
                (Left (A.CMD PROHIBITED ea), Left (A.CMD PROHIBITED eb))
                  | restoredErr ea && restoredErr eb -> pure ()
                _ -> expectationFailure $ "check 5: a request or a forced takeover in the quarantine: " <> show (r5a, r5b)
              runRight_ $ subscribeAllConnections a1 False Nothing
              -- check 6: the second device still holds the connection and sends to the peer
              sendTo a2 ev2 bId b evb aId "after the restore" "check 6"
              -- check 7: the quarantine ends when the second device sent its leases again after new keys were agreed
              waitQuarantineEnd a1
              lost <- withTransaction (store $ agentEnv a1) (`getDevicesRcvLost` [d2])
              when lost $ expectationFailure "check 7: the fence is closed after the quarantine ended"
              -- check 8: the connection comes back by a request, and the first device sends to the peer
              askUntilLease a1 ev1 bId "check 8: the restored device did not get the connection back" (6 :: Int)
              waitEvt "check 8: the second device did not give the connection" ev2 $ isLease bId False
              sendTo a1 ev1 bId b evb aId "back on the first device" "check 8"
              -- check 9: the epoch of the grant back is above the cooperative grant that the backup did not have
              ConnLease {holds = holds9, epoch = epoch9} <- withTransaction (store $ agentEnv a1) (`getConnLease` bId)
              unless (holds9 && epochN epoch9 == 2) $ expectationFailure $ "check 9: the lease after the grant back: " <> show (holds9, epoch9)
  where
    aCfg = agentCfg {leaseFence = FenceConfig {fenceInterval = 2, fenceGrace = 0.5}, messageRetryInterval = fastMessageRetryInterval}
    idFile = testDB <> ".lease-id"
    lastMay xs = if null xs then Nothing else Just (last xs)
    restoredErr = ("the database was restored" `isInfixOf`)
    isLease :: ConnId -> Bool -> ATransmission -> Bool
    isLease conn h = \case
      ("", c, AEvt SAEConn (LEASE h')) -> c == conn && h' == h
      _ -> False
    isMsg :: ConnId -> MsgBody -> ATransmission -> Bool
    isMsg conn body = \case
      ("", c, AEvt SAEConn (Msg' _ _ body')) -> c == conn && body' == body
      _ -> False
    withEvents :: AgentClient -> (TVar [ATransmission] -> IO a) -> IO a
    withEvents c action = do
      ev <- newTVarIO ([] :: [ATransmission])
      withAsync (forever (pGet c >>= \t -> atomically $ modifyTVar' ev (<> [t])) :: IO ()) $ \_ -> action ev
    waitEvt :: String -> TVar [ATransmission] -> (ATransmission -> Bool) -> IO ()
    waitEvt check ev p =
      timeout 60_000000 (atomically $ readTVar ev >>= checkSTM . any p) >>= \case
        Just () -> pure ()
        Nothing -> readTVarIO ev >>= \ts -> expectationFailure $ check <> " in 60 seconds; events: " <> show ts
    -- the peer acknowledges the last message with this body, so that the next one is delivered
    ackLast :: AgentClient -> TVar [ATransmission] -> ConnId -> MsgBody -> IO ()
    ackLast c ev conn body = do
      ts <- readTVarIO ev
      case [rId | ("", c', AEvt SAEConn (Msg' rId _ body')) <- ts, c' == conn, body' == body] of
        [] -> expectationFailure "the message to acknowledge was not received"
        rIds -> runRight_ $ ackMessage c conn (last rIds) Nothing
    -- the client asks again while it waits (every 11 seconds)
    askUntilLease :: AgentClient -> TVar [ATransmission] -> ConnId -> String -> Int -> IO ()
    askUntilLease c ev conn check n = do
      r <- runExceptT $ requestConnection c 1 conn
      either (\e -> expectationFailure $ check <> ": the request failed: " <> show e) pure r
      timeout 11_000000 (atomically $ readTVar ev >>= checkSTM . any (isLease conn True)) >>= \case
        Just () -> pure ()
        Nothing
          | n > 0 -> askUntilLease c ev conn check (n - 1)
          | otherwise -> expectationFailure check
    sendTo :: AgentClient -> TVar [ATransmission] -> ConnId -> AgentClient -> TVar [ATransmission] -> ConnId -> MsgBody -> String -> IO ()
    sendTo from evFrom fromConn to evTo toConn body check = do
      (mId, _) <- runRight $ A.sendMessage from fromConn PQEncOn SMP.noMsgFlags body
      waitEvt (check <> ": the message was not sent") evFrom $ \case
        ("", c, AEvt SAEConn (A.SENT m _)) -> c == fromConn && m == mId
        _ -> False
      waitEvt (check <> ": the peer did not get the message") evTo $ isMsg toConn body
      ackLast to evTo toConn body
    waitQuarantineEnd :: AgentClient -> IO ()
    waitQuarantineEnd c =
      timeout 60_000000 loop >>= \case
        Just () -> pure ()
        Nothing -> expectationFailure "check 7: the quarantine after the restore did not end in 60 seconds"
      where
        loop = do
          q <- withTransaction (store $ agentEnv c) (`getUserDevicesRcvRestored` 1)
          when q $ threadDelay 200000 >> loop

data WaitedEnd = WaitedAnswers | WaitedForgotten
  deriving (Eq, Show)

-- | E9vf10b (R-RESTORE, E8 task 336 comment 993: the strict exit stays, and the client names the device that the
-- quarantine waits for). The first device has two other devices; the third one is offline when the first device starts
-- on a restored database (the chat's mark of an import). The list of the device connections that the quarantine waits
-- for (restoredDeviceConnections) has the third device only, once the second device answered the new keys with its
-- leases; it empties when the third device is back and answers (WaitedAnswers), or when the user forgets it
-- (WaitedForgotten), and the quarantine ends with it.
testRestoredWaitingDevices :: HasTestEnv => WaitedEnd -> IO ()
testRestoredWaitingDevices we =
  withAgent 2 aCfg initAgentServers testDB2 $ \a2 -> do
    (d12, d21, d13, c12) <- withAgent 1 aCfg initAgentServers testDB $ \a1 ->
      withAgent 3 aCfg initAgentServers testDB3 $ \a3 -> do
        ids <- runRight $ do
          (d21, d12) <- makeConnection a1 a2
          confirmDevices a1 d12 a2 d21
          (d31, d13) <- makeConnection a1 a3
          confirmDevices a1 d13 a3 d31
          -- a connection of the user that is not to a device (for the lease fence of check 19)
          (_, c12) <- makeConnection a1 a2
          pure (d12, d21, d13, c12)
        withEvents a1 $ \_ -> withEvents a2 $ \_ -> withEvents a3 $ \_ -> do
          -- check 1: no restore, no device is waited for
          w1 <- runRight $ restoredDeviceConnections a1 1
          unless (null w1) $ expectationFailure $ "check 1: devices waited for without a restore: " <> show w1
          threadDelay 500000
        pure ids
    -- the third device stays offline; the first device starts on a database that the chat imported
    markLeaseStoreRestored testDB
    withEvents a2 $ \_ -> withAgent 1 aCfg initAgentServers testDB $ \a1 -> withEvents a1 $ \_ -> do
      runRight_ $ subscribeAllConnections a1 False Nothing
      -- check 2: once the second device answered, only the third device is waited for
      waitWaited "check 2: the restored device does not wait for the offline device only" a1 [d13]
      -- check 3: it stays so while the third device is offline, and the profile is in the quarantine
      threadDelay 3000000
      w3 <- runRight $ restoredDeviceConnections a1 1
      unless (w3 == [d13]) $ expectationFailure $ "check 3: the devices waited for while the third device is offline: " <> show w3 <> ", expected " <> show ([d13] :: [ConnId])
      q3 <- withTransaction (store $ agentEnv a1) (`getUserDevicesRcvRestored` 1)
      unless q3 $ expectationFailure "check 3: the quarantine ended while the third device is offline"
      case we of
        WaitedAnswers ->
          withAgent 3 aCfg initAgentServers testDB3 $ \a3 -> withEvents a3 $ \_ -> do
            runRight_ $ subscribeAllConnections a3 False Nothing
            -- check 4: the third device answered: no device is waited for
            waitWaited "check 4: the list did not empty when the third device answered" a1 []
            checkQuarantineEnded a1
        WaitedForgotten -> do
          -- check 6 (E9vf10c): the fence for the forget of the third device is open without the loss of it (the
          -- client's forget is allowed), while the fence of the devices is closed by its quarantine
          waitFence "check 6: the fence for the forget of the third device did not open" $ runReaderT (userDevicesFenceOpenForget a1 1 d13) (agentEnv a1)
          open6 <- runReaderT (userDevicesFenceOpen a1 1 Nothing) (agentEnv a1)
          when open6 $ expectationFailure "check 6: the fence of the devices is open while the third device is in the quarantine"
          runRight_ $ forgetDeviceConnection a1 d13
          -- check 4 (E9vf10c, E8's fix): the forget does not end the quarantine: the second device is waited for
          -- again, until it answers the state request after the removal was committed
          w4 <- runRight $ restoredDeviceConnections a1 1
          unless (w4 == [d12]) $ expectationFailure $ "check 4: the list after the user forgot the third device: " <> show w4 <> ", expected " <> show ([d12] :: [ConnId])
          q4 <- withTransaction (store $ agentEnv a1) (`getUserDevicesRcvRestored` 1)
          unless q4 $ expectationFailure "check 4: the forget ended the quarantine"
          -- check 7 (E9vf10c): the forget cleared the loss that the restore set, and the fence of the devices opens
          -- (the commit of the removal waits for it)
          lost7 <- withTransaction (store $ agentEnv a1) (`getDevicesRcvLost` [d13])
          when lost7 $ expectationFailure "check 7: the forgotten device still counts as lost"
          waitFence "check 7: the fence of the devices did not open after the forget" $ runReaderT (userDevicesFenceOpen a1 1 Nothing) (agentEnv a1)
          -- check 19 (E8's re-check, 4): the lease fence of a connection of the user is closed for sending while the second
          -- device is waited for (the fence of the devices is open: check 7)
          open19 <- runReaderT (leaseFenceOpen a1 fenceSend c12) (agentEnv a1)
          when open19 $ expectationFailure "check 19: the lease fence for sending is open while a device waits for the state request"
          -- check 9: requests and forced takeovers stay refused as restored
          refusedRestored "check 9" a1 True
          -- check 10: an LMStateEnd of the second device (after a resync that it starts) does not end the wait
          void $ runRight $ synchronizeRatchet a2 d21 PQSupportOn True
          threadDelay 8000000
          w10 <- runRight $ restoredDeviceConnections a1 1
          unless (w10 == [d12]) $ expectationFailure $ "check 10: an LMStateEnd ended the wait after the forget: " <> show w10
          -- the removal is committed (the client calls it after it told the devices): one request, to the second device
          asked <- runRight $ askDevicesLeaseState a1 1 (Just d13) False
          askId <- case asked of
            [(c', k)] | c' == d12 -> pure k
            _ -> expectationFailure ("the state requests: " <> show asked) >> pure 0
          -- check 20 (E8's re-check, 4): asked again when the client starts, a request that was made is given again with
          -- its ID; asked again otherwise, nothing
          again20 <- runRight $ askDevicesLeaseState a1 1 Nothing True
          unless (again20 == asked) $ expectationFailure $ "check 20: the requests given again at the start: " <> show again20 <> ", expected " <> show asked
          none20 <- runRight $ askDevicesLeaseState a1 1 Nothing False
          unless (null none20) $ expectationFailure $ "check 20: a request made again without the start: " <> show none20
          -- check 23: an LMStateEnd of the second device after the commit (another resync) does not end the wait either
          void $ runRight $ synchronizeRatchet a2 d21 PQSupportOn True
          threadDelay 8000000
          w23 <- runRight $ restoredDeviceConnections a1 1
          unless (w23 == [d12]) $ expectationFailure $ "check 23: an LMStateEnd after the commit ended the wait: " <> show w23
          -- check 22 (E8's re-check, 2): the second device does not answer while its agent has not forgotten a connection
          -- that the client names as removed (here its connection to the first device, which it did not forget)
          answered22 <- runRight $ sendDeviceLeaseState a2 d21 askId [d21]
          when answered22 $ expectationFailure "check 22: the state was sent while a removed device is not forgotten"
          threadDelay 3000000
          w22 <- runRight $ restoredDeviceConnections a1 1
          unless (w22 == [d12]) $ expectationFailure $ "check 22: the wait ended without the forget on the second device: " <> show w22
          -- check 11: an answer to another request does not end the wait
          void $ runRight $ sendDeviceLeaseState a2 d21 (askId + 1) []
          threadDelay 3000000
          w11 <- runRight $ restoredDeviceConnections a1 1
          unless (w11 == [d12]) $ expectationFailure $ "check 11: the answer to another request ended the wait: " <> show w11
          -- check 12: the answer to the request ends it, and requests and forced takeovers are no longer refused as restored
          answered12 <- runRight $ sendDeviceLeaseState a2 d21 askId []
          unless answered12 $ expectationFailure "check 12: the state was not sent"
          waitWaited "check 12: the answer to the state request did not end the wait" a1 []
          checkQuarantineEnded a1
          refusedRestored "check 12" a1 False
          -- check 19: the lease fence for sending opens again
          waitFence "check 19: the lease fence for sending did not open after the wait ended" $ runReaderT (leaseFenceOpen a1 fenceSend c12) (agentEnv a1)
  where
    aCfg = agentCfg {leaseFence = FenceConfig {fenceInterval = 2, fenceGrace = 0.5}, messageRetryInterval = fastMessageRetryInterval}
    withEvents :: AgentClient -> (TVar [ATransmission] -> IO a) -> IO a
    withEvents c action = do
      ev <- newTVarIO ([] :: [ATransmission])
      withAsync (forever (pGet c >>= \t -> atomically $ modifyTVar' ev (<> [t])) :: IO ()) $ \_ -> action ev
    waitWaited :: String -> AgentClient -> [ConnId] -> IO ()
    waitWaited check c expected =
      timeout 60_000000 loop >>= \case
        Just () -> pure ()
        Nothing -> do
          w <- runRight $ restoredDeviceConnections c 1
          expectationFailure $ check <> " in 60 seconds: " <> show w <> ", expected " <> show expected
      where
        loop = do
          w <- runRight $ restoredDeviceConnections c 1
          unless (w == expected) $ threadDelay 200000 >> loop
    -- a request and a forced takeover (of a connection that this device does not have) are refused because the
    -- database was restored (True), or not for that reason (False)
    refusedRestored :: String -> AgentClient -> Bool -> IO ()
    refusedRestored check c expected = do
      ra <- runExceptT $ requestConnection c 1 "no such connection"
      rb <- runExceptT $ takeConnectionForced c 1 "no such connection"
      let restored = \case
            Left (A.CMD PROHIBITED e) -> "the database was restored" `isInfixOf` e
            _ -> False
      unless (restored ra == expected && restored rb == expected) $
        expectationFailure $ check <> ": the request and the forced takeover, expected refused as restored: " <> show expected <> ", got " <> show (ra, rb)
    waitFence :: String -> IO Bool -> IO ()
    waitFence check action =
      timeout 30_000000 loop >>= \case
        Just () -> pure ()
        Nothing -> expectationFailure $ check <> " in 30 seconds"
      where
        loop = action >>= \isOpen -> unless isOpen $ threadDelay 200000 >> loop
    -- check 5: the list and the quarantine agree: it ended with the list
    checkQuarantineEnded :: AgentClient -> IO ()
    checkQuarantineEnded c = do
      q <- withTransaction (store $ agentEnv c) (`getUserDevicesRcvRestored` 1)
      when q $ expectationFailure "check 5: the quarantine did not end with the list of the devices waited for"

-- | E9vf10c (E8's re-check of E9vf10c, 6 (ii) and 5). The user forgot the third device (it is off) before the backup, and
-- the removal was not committed then. On the restored database the forgotten device is not waited for and has no loss of
-- the restore (the forget is the user's exit for it), but its forget counts as one that made the others wait again:
-- the second device's answer to the new keys (LMStateEnd) can predate its own forget of the third device, so it waits
-- for the state request after the commit. No request is made before the commit.
testRestoredForgottenBefore :: HasTestEnv => IO ()
testRestoredForgottenBefore =
  withAgent 2 aCfg initAgentServers testDB2 $ \a2 -> do
    (d12, d21, d13) <- withAgent 1 aCfg initAgentServers testDB $ \a1 ->
      withAgent 3 aCfg initAgentServers testDB3 $ \a3 -> do
        ids@(_, _, d13) <- runRight $ do
          (d21, d12) <- makeConnection a1 a2
          confirmDevices a1 d12 a2 d21
          (d31, d13) <- makeConnection a1 a3
          confirmDevices a1 d13 a3 d31
          pure (d12, d21, d13)
        withEvents a1 $ \_ -> withEvents a2 $ \_ -> withEvents a3 $ \_ -> do
          -- the user forgets the third device; the chat did not commit the removal (the backup is made now)
          runRight_ $ forgetDeviceConnection a1 d13
          threadDelay 500000
        pure ids
    -- the third device stays offline; the first device starts on a database that the chat imported
    markLeaseStoreRestored testDB
    withEvents a2 $ \_ -> withAgent 1 aCfg initAgentServers testDB $ \a1 -> withEvents a1 $ \_ -> do
      runRight_ $ subscribeAllConnections a1 False Nothing
      -- check 13: the forgotten device is not waited for (E8's re-check, 5: the restore sets rcv_restored on it too)
      w13 <- runRight $ restoredDeviceConnections a1 1
      unless (w13 == [d12]) $ expectationFailure $ "check 13: the devices waited for after the restore: " <> show w13 <> ", expected " <> show ([d12] :: [ConnId])
      -- check 14: the restore set no loss for the forgotten device
      lost14 <- withTransaction (store $ agentEnv a1) (`getDevicesRcvLost` [d13])
      when lost14 $ expectationFailure "check 14: the restore set a loss for the device that the user forgot before the backup"
      -- check 15: the second device answered the new keys (its loss is cleared), and it still waits
      waitFence "check 15: the second device did not answer the new keys" $ not <$> withTransaction (store $ agentEnv a1) (`getDevicesRcvLost` [d12])
      threadDelay 1000000
      w15 <- runRight $ restoredDeviceConnections a1 1
      unless (w15 == [d12]) $ expectationFailure $ "check 15: the answer to the new keys ended the wait before the commit of the forgotten device: " <> show w15
      q15 <- withTransaction (store $ agentEnv a1) (`getUserDevicesRcvRestored` 1)
      unless q15 $ expectationFailure "check 15: the quarantine ended before the commit of the forgotten device"
      -- check 16: no state request before the commit
      asked16 <- runRight $ askDevicesLeaseState a1 1 Nothing False
      unless (null asked16) $ expectationFailure $ "check 16: state requests before the commit: " <> show asked16
      -- check 17: the commit makes the request to the second device
      asked <- runRight $ askDevicesLeaseState a1 1 (Just d13) False
      askId <- case asked of
        [(c', k)] | c' == d12 -> pure k
        _ -> expectationFailure ("check 17: the state requests at the commit: " <> show asked) >> pure 0
      -- check 18: its answer ends the wait and the quarantine
      answered <- runRight $ sendDeviceLeaseState a2 d21 askId []
      unless answered $ expectationFailure "check 18: the state was not sent"
      waitWaited "check 18: the answer to the state request did not end the wait" a1 []
      q18 <- withTransaction (store $ agentEnv a1) (`getUserDevicesRcvRestored` 1)
      when q18 $ expectationFailure "check 18: the quarantine did not end with the answer"
  where
    aCfg = agentCfg {leaseFence = FenceConfig {fenceInterval = 2, fenceGrace = 0.5}, messageRetryInterval = fastMessageRetryInterval}
    withEvents :: AgentClient -> (TVar [ATransmission] -> IO a) -> IO a
    withEvents c action = do
      ev <- newTVarIO ([] :: [ATransmission])
      withAsync (forever (pGet c >>= \t -> atomically $ modifyTVar' ev (<> [t])) :: IO ()) $ \_ -> action ev
    waitWaited :: String -> AgentClient -> [ConnId] -> IO ()
    waitWaited check c expected =
      timeout 60_000000 loop >>= \case
        Just () -> pure ()
        Nothing -> do
          w <- runRight $ restoredDeviceConnections c 1
          expectationFailure $ check <> " in 60 seconds: " <> show w <> ", expected " <> show expected
      where
        loop = do
          w <- runRight $ restoredDeviceConnections c 1
          unless (w == expected) $ threadDelay 200000 >> loop
    waitFence :: String -> IO Bool -> IO ()
    waitFence check action =
      timeout 30_000000 loop >>= \case
        Just () -> pure ()
        Nothing -> expectationFailure $ check <> " in 30 seconds"
      where
        loop = action >>= \isOpen -> unless isOpen $ threadDelay 200000 >> loop

-- | E9vf10c (E8's re-check, 6 (i)): the commit of the removal of a forgotten device that no restore quarantine waited for
-- changes nothing of the losses. The third device's message could not be decrypted here (lost), and the user forgot the
-- second and the third device; the client commits the removal of the second one. The third device stays lost (fenced
-- until it is gone: E8, F22 Q2), and a later loss of the second device still counts.
testRemovalCommitNotRearmed :: HasTestEnv => IO ()
testRemovalCommitNotRearmed = withAgentClients3 $ \a1 a2 a3 -> do
  (d12, d13) <- runRight $ do
    (d21, d12) <- makeConnection a1 a2
    confirmDevices a1 d12 a2 d21
    (d31, d13) <- makeConnection a1 a3
    confirmDevices a1 d13 a3 d31
    pure (d12, d13)
  withEvents a1 $ withEvents a2 $ withEvents a3 $ commitNotRearmed a1 d12 d13
  where
    withEvents :: AgentClient -> IO () -> IO ()
    withEvents c = withAsync (forever (void $ pGet c) :: IO ()) . const

commitNotRearmed :: HasCallStack => AgentClient -> ConnId -> ConnId -> IO ()
commitNotRearmed a1 d12 d13 = do
  let st = store $ agentEnv a1
  -- as the agent does on A_CRYPTO of the third device
  withTransaction st $ \db -> markDeviceRcvLost db d13
  -- check 1: it counts as lost
  lost1 <- withTransaction st (`getDevicesRcvLost` [d13])
  unless lost1 $ expectationFailure "check 1: the loss of the third device was not recorded"
  runRight_ $ forgetDeviceConnection a1 d13
  runRight_ $ forgetDeviceConnection a1 d12
  -- check 2: the commit of the removal of the second device makes no state request
  asked <- runRight $ askDevicesLeaseState a1 1 (Just d12) False
  unless (null asked) $ expectationFailure $ "check 2: state requests at the commit without a restore: " <> show asked
  -- check 3: the third device is still lost
  lost3 <- withTransaction st (`getDevicesRcvLost` [d13])
  unless lost3 $ expectationFailure "check 3: the commit of another removal cleared the loss of a forgotten device"
  -- check 4: a later loss of the second device counts
  withTransaction st $ \db -> markDeviceRcvLost db d12
  lost4 <- withTransaction st (`getDevicesRcvLost` [d12])
  unless lost4 $ expectationFailure "check 4: a loss of a forgotten device after the commit of its removal was ignored"

data CommitCase = CommitRecorded | CommitOldDb
  deriving (Eq, Show)

-- | E9vf10c (E8's re-check 2, N1). The user forgot the third device (it is off, it never says that it left), and the
-- removal was committed, outside any restore; then the backup. On the restored database the forget of the third device
-- must not hold the state requests: no commit of it is pending. CommitRecorded: the agent recorded the commit
-- (removal_told), and the quarantine ends when the second device answers the new keys. CommitOldDb: the commit was made
-- before the agent recorded commits (the column is cleared before the backup); the second device's answer waits for a
-- state request, the client says at its start which removals it committed (markDeviceRemovalsTold), and the request
-- after that ends the wait.
testRestoredAfterCommit :: HasTestEnv => CommitCase -> IO ()
testRestoredAfterCommit cc =
  withAgent 2 aCfg initAgentServers testDB2 $ \a2 -> do
    (d12, d21, d13) <- withAgent 1 aCfg initAgentServers testDB $ \a1 ->
      withAgent 3 aCfg initAgentServers testDB3 $ \a3 -> do
        ids@(_, _, d13) <- runRight $ do
          (d21, d12) <- makeConnection a1 a2
          confirmDevices a1 d12 a2 d21
          (d31, d13) <- makeConnection a1 a3
          confirmDevices a1 d13 a3 d31
          pure (d12, d21, d13)
        withEvents a1 $ \_ -> withEvents a2 $ \_ -> withEvents a3 $ \_ -> do
          -- the user forgets the third device, and the chat commits the removal (no restore: no state request)
          runRight_ $ forgetDeviceConnection a1 d13
          asked <- runRight $ askDevicesLeaseState a1 1 (Just d13) False
          unless (null asked) $ expectationFailure $ "setup: state requests at a commit without a restore: " <> show asked
          when (cc == CommitOldDb) $ withTransaction (store $ agentEnv a1) (`DB.execute_` "UPDATE device_conns SET removal_told = 0")
          threadDelay 500000
        pure ids
    markLeaseStoreRestored testDB
    withEvents a2 $ \_ -> withAgent 1 aCfg initAgentServers testDB $ \a1 -> withEvents a1 $ \_ -> do
      runRight_ $ subscribeAllConnections a1 False Nothing
      case cc of
        CommitRecorded ->
          -- check 24: the answer of the second device to the new keys ends the wait and the quarantine
          waitWaited "check 24: the quarantine did not end after a restore with a committed forgotten device" a1 []
        CommitOldDb -> do
          waitFence "check 25: the second device did not answer the new keys" $ not <$> withTransaction (store $ agentEnv a1) (`getDevicesRcvLost` [d12])
          -- the client's start: the removal of the third device was committed (its uid is in the removed list)
          runRight_ $ markDeviceRemovalsTold a1 [d13]
          -- check 25: then a state request is made to the second device, and its answer ends the wait
          asked <- runRight $ askDevicesLeaseState a1 1 Nothing False
          askId <- case asked of
            [(c', k)] | c' == d12 -> pure k
            _ -> expectationFailure ("check 25: the state requests after the client's start: " <> show asked) >> pure 0
          answered <- runRight $ sendDeviceLeaseState a2 d21 askId []
          unless answered $ expectationFailure "check 25: the state was not sent"
          waitWaited "check 25: the answer to the state request did not end the wait" a1 []
      q <- withTransaction (store $ agentEnv a1) (`getUserDevicesRcvRestored` 1)
      when q $ expectationFailure "check 24: the quarantine did not end with the list"
  where
    aCfg = agentCfg {leaseFence = FenceConfig {fenceInterval = 2, fenceGrace = 0.5}, messageRetryInterval = fastMessageRetryInterval}
    withEvents :: AgentClient -> (TVar [ATransmission] -> IO a) -> IO a
    withEvents c action = do
      ev <- newTVarIO ([] :: [ATransmission])
      withAsync (forever (pGet c >>= \t -> atomically $ modifyTVar' ev (<> [t])) :: IO ()) $ \_ -> action ev
    waitWaited :: String -> AgentClient -> [ConnId] -> IO ()
    waitWaited check c expected =
      timeout 60_000000 loop >>= \case
        Just () -> pure ()
        Nothing -> do
          w <- runRight $ restoredDeviceConnections c 1
          expectationFailure $ check <> " in 60 seconds: " <> show w <> ", expected " <> show expected
      where
        loop = do
          w <- runRight $ restoredDeviceConnections c 1
          unless (w == expected) $ threadDelay 200000 >> loop
    waitFence :: String -> IO Bool -> IO ()
    waitFence check action =
      timeout 30_000000 loop >>= \case
        Just () -> pure ()
        Nothing -> expectationFailure $ check <> " in 30 seconds"
      where
        loop = action >>= \isOpen -> unless isOpen $ threadDelay 200000 >> loop

testForgottenGrantDropped :: HasTestEnv => IO ()
testForgottenGrantDropped = withAgentClients3 $ \a1 b a2 -> runRight_ $ do
  (aId, bId) <- makeConnection a1 b
  (d1, d2) <- makeConnection a1 a2
  confirmDevices a1 d2 a2 d1
  exchangeGreetings a1 bId b aId
  giveConn a1 d2 bId
  untilLease a1 bId False
  untilLease a2 bId True
  forgetDeviceConnection a1 d2
  giveConn a2 d1 bId
  untilLease a2 bId False
  liftIO $ threadDelay 3000000
  ConnLease {holds} <- liftIO $ withTransaction (store $ agentEnv a1) (`getConnLease` bId)
  liftIO $ holds `shouldBe` False
  where
    -- the fence of the device that gives can be closed for a moment after it got the connection
    giveConn c deviceConnId connId = go (20 :: Int)
      where
        go n =
          releaseConnections c deviceConnId [connId] >>= \case
            [_] -> pure ()
            _
              | n > 0 -> liftIO (threadDelay 500000) >> go (n - 1)
              | otherwise -> liftIO $ expectationFailure "the connection was not given"
    untilLease :: HasCallStack => AgentClient -> ConnId -> Bool -> ExceptT AgentErrorType IO ()
    untilLease c connId v = liftIO $ timeout 30000000 loop >>= maybe (expectationFailure "no LEASE event in 30 seconds") pure
      where
        loop = pGet c >>= \case
          ("", c', AEvt SAEConn (LEASE v')) | c' == connId && v' == v -> pure ()
          _ -> loop

-- E8, F19, (ii) (E9f3): a connection that another device holds is deleted here only (its queues stay at the routers
-- for that device). What its lease knows of a forced takeover is kept as a notice for the user, and the leases that
-- this device sends again to a device after a resync carry it (getUserForcedEpochs, for the user of a connection).
testDeletedConnTombstone :: HasTestEnv => IO ()
testDeletedConnTombstone = withAgentClients2 $ \a b -> runRight_ $ do
  (_, bId) <- makeConnection a b
  (_, bId') <- makeConnection a b
  let e = Epoch 3 "device"
  liftIO $ withTransaction (store $ agentEnv a) $ \db -> setConnLease db bId ConnLease {holds = False, epoch = e, fe = Epoch 2 "device", fs = e}
  deleteConnection a bId
  liftIO $ do
    withTransaction (store $ agentEnv a) (\db -> getLeaseNotice db 1 bId) `shouldReturn` e
    withTransaction (store $ agentEnv a) (`getUserForcedEpochs` bId') `shouldReturn` [(bId, e)]

-- E8, F19, Q2 (E9f3): a message of the other device that cannot be decrypted with an error that upstream lets pass
-- without a resync (RSAllowed) asks for the resync on a connection to a device: only after a resync the other device
-- sends its leases again. The second device is restored from a backup of its database, so that it sends with a message
-- number that the first device used already in the same chain (RATCHET_EARLIER, RSAllowed upstream).
testDeviceRcvLostResync :: HasTestEnv => IO ()
testDeviceRcvLostResync =
  withAgent 1 agentCfg initAgentServers testDB $ \a1 -> do
    a2 <- getSMPAgentClient' 2 agentCfg initAgentServers testDB2
    (d1, d2) <- runRight $ do
      (d1, d2) <- makeConnection a1 a2
      confirmDevices a1 d2 a2 d1
      -- the second device gets a message of the first one: its next messages are in a new chain, which the backup has
      _ <- sendDeviceMessage a1 d2 SMP.noMsgFlags "zero"
      get a1 =##> \case ("", c, A.SENT _ _) -> c == d2; _ -> False
      get a2 =##> \case ("", c, Msg' _ _ "zero") -> c == d1; _ -> False
      pure (d1, d2)
    threadDelay 500000
    copyFile testDB2 (testDB2 <> ".bak")
    runRight_ $ forM_ (["one", "two"] :: [MsgBody]) $ \m -> do
      _ <- sendDeviceMessage a2 d1 SMP.noMsgFlags m
      get a2 =##> \case ("", c, A.SENT _ _) -> c == d1; _ -> False
      get a1 =##> \case ("", c, Msg' _ _ m') -> c == d2 && m' == m; _ -> False
    disposeAgentClient a2
    threadDelay 250000
    renameFile (testDB2 <> ".bak") testDB2
    a2' <- getSMPAgentClient' 3 agentCfg initAgentServers testDB2
    runRight_ $ do
      subscribeConnection a2' d1
      _ <- sendDeviceMessage a2' d1 SMP.noMsgFlags "three"
      get a2' =##> \case ("", c, A.SENT _ _) -> c == d1; _ -> False
      get a1 =##> \case ("", c, RSYNC RSRequired (Just (RATCHET_EARLIER _)) _) -> c == d2; _ -> False
    disposeAgentClient a2'

-- E8, F11, Q1 (b) (E9f3b): the router of the device connection loses its queues (it starts without its store) and
-- answers AUTH when the holder subscribes. The other device would count a notice that this router refuses with AUTH as
-- read. Then the router is restored from its store log: the queue is there again and the holder subscribes it, but
-- what was sent to it in between is not. The holder does not send on its leased connection, does not ask for a
-- connection and does not take one by force (the model's quarantine) until the device connection is deleted.
testDeviceRcvAuth :: HasTestEnv => (ASrvTransport, AStoreType) -> IO ()
testDeviceRcvAuth (t, ASType qsType _) =
  withSmpServerConfigOn t (cfgS2QS qsType) testPort2 $ \_ ->
    withAgent 1 a1Cfg servers2 testDB $ \a1 ->
      withAgent 2 agentCfg servers2 testDB2 $ \b ->
        withAgent 3 agentCfg initAgentServers testDB3 $ \a2 -> do
          -- the conversation is on the second router, the device connection on the first one
          (aId, bId, d2) <- withSmpServerConfigOn t storeLogCfg testPort $ \_ -> runRight $ do
            (aId, bId) <- makeConnection a1 b
            liftIO $ setProtocolServers a1 1 [noAuthSrvCfg testSMPServer]
            (d1, d2) <- makeConnection a1 a2
            confirmDevices a1 d2 a2 d1
            -- check 1: the fence is open
            exchangeGreetings a1 bId b aId
            pure (aId, bId, d2)
          -- the first router starts without its queues
          withSmpServerConfigOn t lostCfg testPort $ \_ -> do
            -- check 2: AUTH to the subscription is recorded
            refused <- timeout 30000000 $ untilRefused a1 d2
            refused `shouldBe` Just ()
          -- the first router is restored from its store log
          withSmpServerConfigOn t storeLogCfg testPort $ \_ -> runRight_ $ do
            subscribeConnection a1 d2
            liftIO $ threadDelay 1000000
            (mId, _) <- A.sendMessage a1 bId PQEncOn SMP.noMsgFlags "held back"
            liftIO $ threadDelay 3000000
            -- check 3: not sent while the device connection is there
            liftIO $ noMessages b "the holder must not send after the router of a device answered AUTH"
            -- check 4: no request
            Left (A.CMD PROHIBITED _) <- tryError $ requestConnection a1 1 bId
            -- check 5: no forced takeover
            Left (A.CMD PROHIBITED _) <- tryError $ takeConnectionForced a1 1 bId
            -- check 6: the device connection is deleted (it is set up again): the fence of the device connection is gone
            deleteConnection a1 d2
            sent <- liftIO $ timeout 30000000 $ untilSent a1 bId mId
            liftIO $ sent `shouldBe` Just ()
            get b =##> \case ("", c, Msg' _ _ "held back") -> c == aId; _ -> False
  where
    a1Cfg = agentCfg {messageRetryInterval = fastMessageRetryInterval}
    servers2 = initAgentServers {smp = userServers [testSMPServer2]}
    storeLogCfg = withServerCfg cfg $ \cfg_ -> ASrvCfg SQSMemory SMSMemory cfg_ {serverStoreCfg = SSCMemory $ Just $ StorePaths testStoreLogFile Nothing}
    lostCfg = withServerCfg cfg $ \cfg_ -> ASrvCfg SQSMemory SMSMemory cfg_ {serverStoreCfg = SSCMemory Nothing}
    untilRefused :: AgentClient -> ConnId -> IO ()
    untilRefused c connId =
      withTransaction (store $ agentEnv c) (`getDevicesRcvAuth` [connId]) >>= \case
        True -> pure ()
        False -> threadDelay 100000 >> untilRefused c connId
    untilSent :: AgentClient -> ConnId -> AgentMsgId -> IO ()
    untilSent c connId mId =
      pGet c >>= \case
        ("", c', AEvt SAEConn (A.SENT m _)) | c' == connId && m == mId -> pure ()
        _ -> untilSent c connId mId

-- | The sign that the device whose router refused a notice with AUTH is gone (E9vf4).
data GoneSign = GoneForgotten | GoneLeft

-- | E9vf4 (E9v, finding 4; E8, F29 (a)): the router of a device refuses the notice of a forced takeover with AUTH. Here
-- the device deleted its queue without telling; for the device that takes the connection that is the same as a router
-- that lost its store while the device lives, which can come back from a backup before the device sees an AUTH. Without
-- a sign that the device is gone the notice does not count as read: the takeover does not end, the notice waits, and
-- the client is told that the device cannot be reached (DEV_UNREACHABLE). The takeover ends after a sign that the device
-- is gone: the user forgets it (GoneForgotten: forgotten = 1 is the user's confirmation, LeaseX's QuarExit), or the
-- connection to it is deleted (GoneLeft: as the chat does when the device said that it left). The first device has the
-- default retry intervals (the slow retry is 5 minutes): the forget makes the delivery try again at once.
-- The first device does not hold the connection, as after it gave it to the device: the lease is set in its store.
testForcedNoticeAuth :: HasTestEnv => GoneSign -> IO ()
testForcedNoticeAuth gone =
  withAgent 1 aCfg initAgentServers testDB $ \a1 ->
    withAgent 2 agentCfg initAgentServers testDB2 $ \b ->
      withAgent 3 agentCfg initAgentServers testDB3 $ \a2 -> do
        (bId, d2) <- authNoticeSetup a1 b a2
        withTransaction (store $ agentEnv a1) $ \db -> setConnHolds db bId False
        True <- runRight $ takeConnectionForced a1 1 bId
        -- twice the wait of a takeover (4.5 s: interval 2 s, grace 0.5 s, clock tolerance 2 s)
        evts <- eventsFor a1 9000000
        -- check 1: the takeover did not end
        when (any (authLeaseTrue bId) evts) $ expectationFailure "check 1: the takeover ended after AUTH without a sign that the device is gone"
        authHeld a1 bId `shouldReturn` False
        -- check 2: the client was told that the device cannot be reached, once (the slow retry is 5 minutes)
        let told = length $ filter (unreachableEvt d2) evts
        unless (told == 1) $ expectationFailure $ "check 2: DEV_UNREACHABLE for the device " <> show told <> " times, expected once"
        -- check 3: the notice still waits
        hasWork <- runRight $ connectionHasWork a1 d2
        unless hasWork $ expectationFailure "check 3: the notice refused with AUTH does not wait any more"
        -- check 4: after the sign that the device is gone the takeover ends, when the notice aged
        t0 <- getCurrentTime
        runRight_ $ case gone of
          GoneForgotten -> forgetDeviceConnection a1 d2
          GoneLeft -> deleteConnectionAsync a1 False d2
        ended <- timeout 30000000 $ authUntilEvt a1 $ authLeaseTrue bId
        when (isNothing ended) $ expectationFailure "check 4: the takeover did not end in 30 s after the sign that the device is gone"
        t1 <- getCurrentTime
        diffUTCTime t1 t0 >= 4.5 `shouldBe` True
        authHeld a1 bId `shouldReturn` True
        log1 <- withTransaction (store $ agentEnv a1) (`getLeaseLog` bId)
        map logEvent log1 `shouldBe` [LLForcing, LLForced]
  where
    aCfg = agentCfg {leaseFence = FenceConfig {fenceInterval = 2, fenceGrace = 0.5}}

-- | E9vf4: the notice of a removal (LMRemoved) that the router of the device refuses with AUTH is not given up while
-- the device is not forgotten here: it waits, and the client is told that the device cannot be reached. The chat waits
-- for the notice (SENT, or MERR with AUTH, which it counts as read). When the user forgot the device, the delivery tries
-- again at once and the notice is given up with AUTH (MERR).
testRemovalNoticeAuth :: HasTestEnv => IO ()
testRemovalNoticeAuth =
  withAgent 1 agentCfg initAgentServers testDB $ \a1 ->
    withAgent 2 agentCfg initAgentServers testDB2 $ \b ->
      withAgent 3 agentCfg initAgentServers testDB3 $ \a2 -> do
        (_, d2) <- authNoticeSetup a1 b a2
        runRight_ $ sendDeviceRemoved a1 d2
        evts <- eventsFor a1 3000000
        -- check 1: the notice was not given up
        when (any (authRefused d2) evts) $ expectationFailure "check 1: the removal was given up with AUTH while the device is not forgotten"
        -- check 2: the client was told that the device cannot be reached
        let told = length $ filter (unreachableEvt d2) evts
        unless (told == 1) $ expectationFailure $ "check 2: DEV_UNREACHABLE for the device " <> show told <> " times, expected once"
        -- check 3: the notice still waits
        hasWork <- runRight $ connectionHasWork a1 d2
        unless hasWork $ expectationFailure "check 3: the removal refused with AUTH does not wait any more"
        -- check 4: the user forgot the device: the notice is given up with AUTH, at once (not after the slow retry)
        runRight_ $ forgetDeviceConnection a1 d2
        given <- timeout 30000000 $ authUntilEvt a1 $ authRefused d2
        when (isNothing given) $ expectationFailure "check 4: the removal was not given up in 30 s after the device was forgotten"
        runRight (connectionHasWork a1 d2) `shouldReturn` False

-- | The first device has the connection to the peer, and the second device deleted its connection to the first one,
-- with its queue at the router, without telling: the router answers AUTH to what the first device sends to it. Before,
-- the first device delivered everything else it had for the second device.
authNoticeSetup :: HasTestEnv => AgentClient -> AgentClient -> AgentClient -> IO (ConnId, ConnId)
authNoticeSetup a1 b a2 = do
  (bId, d1, d2) <- runRight $ do
    (aId, bId) <- makeConnection a1 b
    (d1, d2) <- makeConnection a1 a2
    confirmDevices a1 d2 a2 d1
    exchangeGreetings a1 bId b aId
    pure (bId, d1, d2)
  deliveredToDevice a1 d2
  runRight_ $ deleteConnection a2 d1
  pure (bId, d2)

-- | All events of the agent for this time (MWARN is skipped by pGet).
eventsFor :: AgentClient -> Int -> IO [ATransmission]
eventsFor c t = do
  v <- newTVarIO []
  void $ timeout t $ forever $ pGet c >>= \evt -> atomically $ modifyTVar' v (evt :)
  reverse <$> readTVarIO v

authLeaseTrue :: ConnId -> ATransmission -> Bool
authLeaseTrue connId = \case ("", c, AEvt SAEConn (LEASE True)) -> c == connId; _ -> False

unreachableEvt :: ConnId -> ATransmission -> Bool
unreachableEvt d = \case ("", c, AEvt SAEConn (DEV_UNREACHABLE _)) -> c == d; _ -> False

authRefused :: ConnId -> ATransmission -> Bool
authRefused d = \case
  ("", c, AEvt SAEConn (MERR _ (SMP _ AUTH))) -> c == d
  ("", c, AEvt SAEConn (MERRS _ (SMP _ AUTH))) -> c == d
  _ -> False

authHeld :: AgentClient -> ConnId -> IO Bool
authHeld c connId = (\ConnLease {holds} -> holds) <$> withTransaction (store $ agentEnv c) (`getConnLease` connId)

authUntilEvt :: AgentClient -> (ATransmission -> Bool) -> IO ()
authUntilEvt c p = pGet c >>= \evt -> unless (p evt) (authUntilEvt c p)

-- | b49d's stale request race in the lease layer alone (the b48 copy of testLeaseStaleRequestAfterStart of the E9vf8
-- line, without park code). Three devices of one user and the peer; the second and the third device are connected.
-- The second device (the old holder) holds the connection and is away; the user forgets it on the first device, which
-- takes the connection by force; the peer sends nothing to the old generation. The third device asks (its request goes
-- to the first and the second device) and gets the connection from the first one. Then the second device comes back
-- with the request of the third device in its queue, ahead of anything that tells it of the takeover: does its grant on
-- that request lose a message, leave the connection stuck, or leave a device without agreed keys?
testLeaseStaleRequestB48 :: HasTestEnv => IO ()
testLeaseStaleRequestB48 =
  withAgent 1 aCfgE initAgentServers testDB $ \a1 ->
    withAgent 2 agentCfg initAgentServers testDB2 $ \b -> do
      a2 <- getSMPAgentClient' 3 aCfgE initAgentServers testDB3
      withAgent 4 aCfgE initAgentServers staleDB4 $ \a3 -> do
        (aId, bId, d2) <- runRight $ do
          (aId', bId') <- makeConnection a1 b
          (d1', d2') <- makeConnection a1 a2
          (d31', d3') <- makeConnection a1 a3
          (d32', d23') <- makeConnection a2 a3
          confirmDevices a1 d2' a2 d1'
          confirmDevices a1 d3' a3 d31'
          confirmDevices a2 d23' a3 d32'
          exchangeGreetings a1 bId' b aId'
          pure (aId', bId', d2')
        withStaleEvents a1 $ \ev1 -> withStaleEvents a2 $ \ev2 -> withStaleEvents b $ \_ -> withStaleEvents a3 $ \_ -> do
          runRight_ $ requestConnection a2 1 bId
          waitStaleEvt "setup: the first device did not give the connection" ev1 $ staleLease bId False
          waitStaleEvt "setup: the second device did not get the connection" ev2 $ staleLease bId True
        disposeAgentClient a2
        withStaleEvents a1 $ \ev1 -> withStaleEvents b $ \evb -> withStaleEvents a3 $ \ev3 -> do
          runRight_ $ forgetDeviceConnection a1 d2
          True <- runRight $ takeConnectionForced a1 1 bId
          waitStaleEvt "setup: the first device did not take the connection" ev1 $ staleLease bId True
          waitStaleEvt "setup: the first device did not agree the keys" ev1 $ ratchetSyncP' bId RSOk
          waitStaleEvt "setup: the peer did not agree the keys" evb $ ratchetSyncP' aId RSOk
          runRight_ $ requestConnection a3 1 bId
          waitStaleEvt "setup: the first device did not give the connection" ev1 $ staleLease bId False
          waitStaleEvt "setup: the third device did not get the connection" ev3 $ staleLease bId True
          staleExchange a3 ev3 bId b evb aId "setup"
          withAgent 3 aCfgE initAgentServers testDB3 $ \a2' -> withStaleEvents a2' $ \ev2 ->
            withStaleDiag [("first device", a1), ("second device", a2'), ("third device", a3)] $ do
              runRight_ $ subscribeAllConnections a2' False Nothing
              threadDelay 10000000
              log2 <- withTransaction (store $ agentEnv a2') (`getLeaseLog` bId)
              putStrLn $ "DIAG stale request (b48): the second device's lease log after its start: " <> show (map logEvent log2)
              -- check 1: the third device holds, the others do not
              hs <- forM ([a1, a2', a3] :: [AgentClient]) (`staleHeld` bId)
              unless (hs == ([False, False, True] :: [Bool])) $ expectationFailure $ "check 1: holders (first, second, third): " <> show hs
              -- check 2: the third device took one grant (the first device's); a grant of the old chain was refused
              log3 <- withTransaction (store $ agentEnv a3) (`getLeaseLog` bId)
              let accepted = length $ filter (== LLAccepted) $ map logEvent log3
              unless (accepted == 1) $ expectationFailure $ "check 2: the third device accepted " <> show accepted <> " grants: " <> show (map logEvent log3)
              -- check 3: the second device's client was not told that it holds the connection after the start
              evs2 <- readTVarIO ev2
              when (any (staleLease bId True) evs2) $ expectationFailure "check 3: the second device said it holds after its start"
              -- check 4: nothing of the second device waits to be sent on the connection, and it has no ratchet to send with
              pending2 <- withTransaction (store $ agentEnv a2') (`getPendingSndMsgs` bId)
              unless (null pending2) $ expectationFailure $ "check 4: the second device has messages waiting: " <> show (length pending2)
              rc2 <- withTransaction (store $ agentEnv a2') (`connHasRatchet` bId)
              when rc2 $ expectationFailure "check 4: the second device has a ratchet of the connection"
              -- check 5: the third device and the peer still exchange messages both ways
              staleExchange a3 ev3 bId b evb aId "check 5"

-- | E9vf11 (E8's check of b49d, fix (c)), the form with the notice in msgQ: the second device (the old holder) holds
-- the connection and is away; the third device asks for it (its request goes to the first and the second device), and
-- then the first device takes it by force (its notice goes to the second and the third device). The second device comes
-- back and subscribes the connection to the third device first, in the same batch as the connection to the first
-- device: the request comes into msgQ ahead of the notice. It must not give the connection on that request: its grant
-- waits until the request is acknowledged and all that was received is processed, and the notice forces it away first.
-- (The order in msgQ is the order of the batch, the order of the connections given to subscribeConnections: not checked
-- here.)
testLeaseGrantFenceMsgQ :: HasTestEnv => IO ()
testLeaseGrantFenceMsgQ =
  withAgent 1 aCfgE initAgentServers testDB $ \a1 ->
    withAgent 2 agentCfg initAgentServers testDB2 $ \b -> do
      a2 <- getSMPAgentClient' 3 aCfgE initAgentServers testDB3
      withAgent 4 aCfgE initAgentServers staleDB4 $ \a3 -> do
        (aId, bId, d21, d23) <- runRight $ do
          (aId', bId') <- makeConnection a1 b
          (d1', d2') <- makeConnection a1 a2
          (d31', d3') <- makeConnection a1 a3
          (d32', d23') <- makeConnection a2 a3
          confirmDevices a1 d2' a2 d1'
          confirmDevices a1 d3' a3 d31'
          confirmDevices a2 d23' a3 d32'
          exchangeGreetings a1 bId' b aId'
          pure (aId', bId', d1', d23')
        withStaleEvents a1 $ \ev1 -> withStaleEvents a2 $ \ev2 -> withStaleEvents b $ \_ -> withStaleEvents a3 $ \_ -> do
          runRight_ $ requestConnection a2 1 bId
          waitStaleEvt "setup: the first device did not give the connection" ev1 $ staleLease bId False
          waitStaleEvt "setup: the second device did not get the connection" ev2 $ staleLease bId True
        disposeAgentClient a2
        withStaleEvents a1 $ \ev1 -> withStaleEvents b $ \evb -> withStaleEvents a3 $ \ev3 -> do
          -- the request of the third device waits at the router of the second device, ahead of the notice
          runRight_ $ requestConnection a3 1 bId
          threadDelay 2000000
          True <- runRight $ takeConnectionForced a1 1 bId
          waitStaleEvt "setup: the first device did not take the connection" ev1 $ staleLease bId True
          waitStaleEvt "setup: the first device did not agree the keys" ev1 $ ratchetSyncP' bId RSOk
          waitStaleEvt "setup: the peer did not agree the keys" evb $ ratchetSyncP' aId RSOk
          withAgent 3 aCfgE initAgentServers testDB3 $ \a2' -> withStaleEvents a2' $ \ev2 ->
            withStaleDiag [("first device", a1), ("second device", a2'), ("third device", a3)] $ do
              atomically $ writeTVar (leaseTestReqsHeld a2') (Just M.empty)
              _ <- runRight $ subscribeConnections a2' [d23, d21, bId]
              threadDelay 10000000
              -- the setup's order (E8, research/E8-check-b49d.md, 7.4): the second device read the request while it
              -- still held the connection, so the request came ahead of the notice. Without it the checks below pass
              -- also without the fix.
              reqsHeld <- maybe 0 (M.findWithDefault 0 bId) <$> readTVarIO (leaseTestReqsHeld a2')
              when (reqsHeld < 1) $ expectationFailure "setup: order: the second device read the notice before the request"
              log2 <- map logEvent <$> withTransaction (store $ agentEnv a2') (`getLeaseLog` bId)
              -- check 1: the first device holds, the others do not
              hs <- forM ([a1, a2', a3] :: [AgentClient]) (`staleHeld` bId)
              unless (hs == ([True, False, False] :: [Bool])) $ expectationFailure $ "check 1: holders (first, second, third): " <> show hs
              -- check 2: the second device gave nothing on the request and was forced away by the notice
              when (LLGranted `elem` log2) $ expectationFailure $ "check 2: the second device granted: " <> show log2
              unless (LLForcedAway `elem` log2) $ expectationFailure $ "check 2: the second device was not forced away: " <> show log2
              -- check 3: no grant reached the third device
              log3 <- map logEvent <$> withTransaction (store $ agentEnv a3) (`getLeaseLog` bId)
              when (LLAccepted `elem` log3 || LLRejected `elem` log3) $ expectationFailure $ "check 3: the third device got a grant: " <> show log3
              evs3 <- readTVarIO ev3
              when (any (staleLease bId True) evs3) $ expectationFailure "check 3: the third device said it holds"
              -- check 4: the second device's client was not told that it holds after the start
              evs2 <- readTVarIO ev2
              when (any (staleLease bId True) evs2) $ expectationFailure "check 4: the second device said it holds after its start"
              -- check 5: the first device and the peer still exchange messages both ways
              staleExchange a1 ev1 bId b evb aId "check 5"

-- | E9vf11 (E8's check of b49d, fix (c)), the form with the notice behind the request on the same queue ("ask, then
-- force"): the second device holds the connection and is away; the first device asks for it, gets no answer, and takes
-- it by force. The second device comes back with the request and the notice in that order on the queue from the first
-- device. It must not give the connection on the request: its grant waits until the request is acknowledged and what
-- the router delivers after it is processed, and the notice forces it away first. Before, it gave the connection in
-- the thread that processes the request, the first device refused the grant of the old chain, and the ratchet of the
-- second device was lost.
testLeaseGrantFenceSameQueue :: HasTestEnv => IO ()
testLeaseGrantFenceSameQueue =
  withAgent 1 aCfgE initAgentServers testDB $ \a1 ->
    withAgent 2 agentCfg initAgentServers testDB2 $ \b -> do
      a2 <- getSMPAgentClient' 3 aCfgE initAgentServers testDB3
      (aId, bId) <- runRight $ do
        (aId', bId') <- makeConnection a1 b
        (d1', d2') <- makeConnection a1 a2
        confirmDevices a1 d2' a2 d1'
        exchangeGreetings a1 bId' b aId'
        pure (aId', bId')
      withStaleEvents a1 $ \ev1 -> withStaleEvents a2 $ \ev2 -> withStaleEvents b $ \_ -> do
        runRight_ $ requestConnection a2 1 bId
        waitStaleEvt "setup: the first device did not give the connection" ev1 $ staleLease bId False
        waitStaleEvt "setup: the second device did not get the connection" ev2 $ staleLease bId True
      disposeAgentClient a2
      withStaleEvents a1 $ \ev1 -> withStaleEvents b $ \evb -> do
        -- ask, get no answer, force: the request waits at the router of the second device, ahead of the notice
        runRight_ $ requestConnection a1 1 bId
        threadDelay 2000000
        True <- runRight $ takeConnectionForced a1 1 bId
        waitStaleEvt "setup: the first device did not take the connection" ev1 $ staleLease bId True
        waitStaleEvt "setup: the first device did not agree the keys" ev1 $ ratchetSyncP' bId RSOk
        waitStaleEvt "setup: the peer did not agree the keys" evb $ ratchetSyncP' aId RSOk
        withAgent 3 aCfgE initAgentServers testDB3 $ \a2' -> withStaleEvents a2' $ \ev2 ->
          withStaleDiag [("first device", a1), ("second device", a2')] $ do
            runRight_ $ subscribeAllConnections a2' False Nothing
            threadDelay 10000000
            log2 <- map logEvent <$> withTransaction (store $ agentEnv a2') (`getLeaseLog` bId)
            -- check 1: the first device holds, the second does not
            hs <- forM ([a1, a2'] :: [AgentClient]) (`staleHeld` bId)
            unless (hs == ([True, False] :: [Bool])) $ expectationFailure $ "check 1: holders (first, second): " <> show hs
            -- check 2: the second device gave nothing on the request and was forced away by the notice
            when (LLGranted `elem` log2) $ expectationFailure $ "check 2: the second device granted: " <> show log2
            unless (LLForcedAway `elem` log2) $ expectationFailure $ "check 2: the second device was not forced away: " <> show log2
            -- check 3: the first device refused no grant of the old chain
            log1 <- map logEvent <$> withTransaction (store $ agentEnv a1) (`getLeaseLog` bId)
            when (LLRejected `elem` log1) $ expectationFailure $ "check 3: the first device refused a grant: " <> show log1
            -- check 4: the second device's client was not told that it holds after the start
            evs2 <- readTVarIO ev2
            when (any (staleLease bId True) evs2) $ expectationFailure "check 4: the second device said it holds after its start"
            -- check 5: the first device and the peer still exchange messages both ways
            staleExchange a1 ev1 bId b evb aId "check 5"

-- | Whether the agent holds the connection: it has the connection, and its lease says so. getConnLease says "held" for
-- a connection without a lease row (a connection made before the leases), and so for a connection that the agent does
-- not have at all: the third device of testLeaseGrantFenceMsgQ, which asked and got nothing (b51).
staleHeld :: AgentClient -> ConnId -> IO Bool
staleHeld c connId =
  withTransaction (store $ agentEnv c) (`getConn` connId) >>= \case
    Right _ -> authHeld c connId
    Left _ -> pure False

staleDB4 :: HasTestEnv => FilePath
staleDB4 = testPath "smp-agent4-stale.test.protocol.db"

withStaleEvents :: AgentClient -> (TVar [ATransmission] -> IO a) -> IO a
withStaleEvents c action = do
  ev <- newTVarIO ([] :: [ATransmission])
  withAsync (forever (pGet c >>= \t -> atomically $ modifyTVar' ev (<> [t])) :: IO ()) $ \_ -> action ev

waitStaleEvt :: String -> TVar [ATransmission] -> (ATransmission -> Bool) -> IO ()
waitStaleEvt check ev p =
  timeout 60_000000 (atomically $ readTVar ev >>= checkSTM . any p) >>= \case
    Just () -> pure ()
    Nothing -> readTVarIO ev >>= \ts -> expectationFailure $ check <> " in 60 seconds; events: " <> show ts

staleLease :: ConnId -> Bool -> ATransmission -> Bool
staleLease conn h = \case
  ("", c, AEvt SAEConn (LEASE h')) -> c == conn && h' == h
  _ -> False

staleExchange :: AgentClient -> TVar [ATransmission] -> ConnId -> AgentClient -> TVar [ATransmission] -> ConnId -> String -> IO ()
staleExchange a ev connId b evb peerConnId check = do
  (mId, _) <- runRight $ A.sendMessage a connId PQEncOn SMP.noMsgFlags "from the holder"
  waitStaleEvt (check <> ": the holder did not send") ev $ \case ("", c, AEvt SAEConn (A.SENT m _)) -> c == connId && m == mId; _ -> False
  waitStaleEvt (check <> ": the peer did not get it") evb $ \case ("", c, AEvt SAEConn (Msg' _ _ "from the holder")) -> c == peerConnId; _ -> False
  _ <- runRight $ A.sendMessage b peerConnId PQEncOn SMP.noMsgFlags "from the peer"
  waitStaleEvt (check <> ": the holder did not get the peer's message") ev $ \case ("", c, AEvt SAEConn (MSG _ _ "from the peer")) -> c == connId; _ -> False

-- | On a failure, the lease state of each agent (every table whose name starts with lease_, conn_leases and
-- device_conns; blobs over 40 bytes by their length), then the failure again.
withStaleDiag :: [(String, AgentClient)] -> IO a -> IO a
withStaleDiag agents action = action `catchAny` \e -> do
  forM_ agents $ \(name, c) -> do
    dump <- tryAny $ withTransaction (store $ agentEnv c) staleDiagDump
    putStrLn $ "LEASEDIAG " <> name <> ":\n" <> either (\e' -> "  (no dump: " <> show e' <> ")") id dump
  throwIO e

staleDiagDump :: DB.Connection -> IO String
staleDiagDump db = do
  tables <- map fromOnly <$> (DB.query_ db "SELECT name FROM sqlite_master WHERE type = 'table' AND (name LIKE 'lease_%' OR name IN ('conn_leases', 'device_conns')) AND name NOT LIKE 'lease_migrations%' ORDER BY name" :: IO [Only T.Text])
  ts <- forM tables $ \t -> do
    cols <- map fromOnly <$> (DB.query_ db (fromString $ "SELECT name FROM pragma_table_info('" <> T.unpack t <> "')") :: IO [Only T.Text])
    let cell col = "quote(CASE WHEN typeof(" <> col <> ") = 'blob' AND length(" <> col <> ") > 40 THEN 'blob:' || length(" <> col <> ") ELSE " <> col <> " END)"
        expr = T.intercalate " || ' | ' || " $ map cell cols
        select q = map fromOnly <$> (DB.query_ db (fromString $ T.unpack q) :: IO [Only T.Text])
    rows <- (reverse <$> select ("SELECT " <> expr <> " FROM " <> t <> " ORDER BY rowid DESC LIMIT 40")) `catchAny` \_ -> select ("SELECT " <> expr <> " FROM " <> t <> " LIMIT 40")
    pure $ "  " <> T.unpack t <> " (" <> T.unpack (T.intercalate ", " cols) <> "):\n" <> concatMap (\r -> "    " <> T.unpack r <> "\n") rows
  pending <- DB.query_ db "SELECT hex(conn_id), count(*) FROM snd_message_deliveries GROUP BY conn_id" :: IO [(T.Text, Int)]
  pure $ concat ts <> "  snd_message_deliveries per connection: " <> show pending <> "\n"

#endif
testSendMessagesB2 :: HasTestEnv => IO ()
testSendMessagesB2 = withAgentClients3 $ \a b c -> runRight_ $ do
  (abId, bId) <- makeConnection a b
  (acId, cId) <- makeConnection a c
  let msg connId body = msgVR connId $ vrValue body
  [SentB 2, SentB 3, SentB 4, SentB 2, SentB 3] <-
    sendMessagesB a ([msg bId "msg 1", msg "" "msg 2", msg "" "msg 3", msg cId "msg 4", msg "" "msg 5"] :: [Either AgentErrorType MsgReq])
  liftIO $
    getInAnyOrder
      a
      [ \case ("", cId', AEvt SAEConn (SENT 2)) -> cId' == bId; _ -> False,
        \case ("", cId', AEvt SAEConn (SENT 3)) -> cId' == bId; _ -> False,
        \case ("", cId', AEvt SAEConn (SENT 4)) -> cId' == bId; _ -> False,
        \case ("", cId', AEvt SAEConn (SENT 2)) -> cId' == cId; _ -> False,
        \case ("", cId', AEvt SAEConn (SENT 3)) -> cId' == cId; _ -> False
      ]
  receiveMsg b abId 2 "msg 1"
  receiveMsg b abId 3 "msg 2"
  receiveMsg b abId 4 "msg 3"
  receiveMsg c acId 2 "msg 4"
  receiveMsg c acId 3 "msg 5"
  let msg' connId i body = msgVR connId $ VRValue (Just i) body
  [SentB 5, SentB 6, SentB 4, SentB 5] <-
    sendMessagesB a ([msg' bId 0 "msg 5", msg' "" 1 "msg 6", msgVR cId (VRRef 0), msgVR "" (VRRef 1)] :: [Either AgentErrorType MsgReq])
  liftIO $
    getInAnyOrder
      a
      [ \case ("", cId', AEvt SAEConn (SENT 5)) -> cId' == bId; _ -> False,
        \case ("", cId', AEvt SAEConn (SENT 6)) -> cId' == bId; _ -> False,
        \case ("", cId', AEvt SAEConn (SENT 4)) -> cId' == cId; _ -> False,
        \case ("", cId', AEvt SAEConn (SENT 5)) -> cId' == cId; _ -> False
      ]
  receiveMsg b abId 5 "msg 5"
  receiveMsg b abId 6 "msg 6"
  receiveMsg c acId 4 "msg 5"
  receiveMsg c acId 5 "msg 6"
  where
    msgVR connId mbr = Right (connId, PQEncOn, SMP.noMsgFlags, mbr)

pattern SentB :: AgentMsgId -> Either AgentErrorType (AgentMsgId, PQEncryption)
pattern SentB msgId <- Right (msgId, PQEncOn)

receiveMsg :: AgentClient -> ConnId -> AgentMsgId -> MsgBody -> ExceptT AgentErrorType IO ()
receiveMsg c cId msgId msg = do
  get c =##> \case ("", cId', Msg' mId' PQEncOn msg') -> cId' == cId && mId' == msgId && msg' == msg; _ -> False
  ackMessage c cId msgId Nothing

testAsyncCommands :: AgentClient -> AgentClient -> AgentMsgId -> IO ()
testAsyncCommands alice bob baseId =
  runRight_ $ do
    bobId <- prepareConnectionToCreate alice 1 True SCMInvitation PQSupportOn
    createConnectionAsync alice "1" bobId True SCMInvitation IKPQOn False SMSubscribe
    ("1", bobId', INV (ACR _ qInfo)) <- get alice
    liftIO $ bobId' `shouldBe` bobId
    (aliceId, _) <- prepareConnectionToJoin bob 1 True qInfo PQSupportOn
    joinConnectionAsync bob "2" False aliceId True qInfo "bob's connInfo" PQSupportOn SMSubscribe
    ("2", aliceId', JOINED sqSecured') <- get bob
    liftIO $ do
      aliceId' `shouldBe` aliceId
      sqSecured' `shouldBe` True
    ("", _, CONF confId _ "bob's connInfo") <- get alice
    allowConnectionAsync alice "3" bobId confId "alice's connInfo"
    get alice =##> \case ("3", _, OK) -> True; _ -> False
    get alice ##> ("", bobId, CON)
    get bob ##> ("", aliceId, INFO "alice's connInfo")
    get bob ##> ("", aliceId, CON)
    -- message IDs 1 to 3 get assigned to control messages, so first MSG is assigned ID 4
    1 <- msgId <$> sendMessage alice bobId SMP.noMsgFlags "hello"
    get alice ##> ("", bobId, SENT $ baseId + 1)
    2 <- msgId <$> sendMessage alice bobId SMP.noMsgFlags "how are you?"
    get alice ##> ("", bobId, SENT $ baseId + 2)
    get bob =##> \case ("", c, Msg "hello") -> c == aliceId; _ -> False
    ackMessageAsync bob "4" aliceId (baseId + 1) Nothing
    inAnyOrder
      (get bob)
      [ \case ("4", _, OK) -> True; _ -> False,
        \case ("", c, Msg "how are you?") -> c == aliceId; _ -> False
      ]
    ackMessageAsync bob "5" aliceId (baseId + 2) Nothing
    get bob =##> \case ("5", _, OK) -> True; _ -> False
    3 <- msgId <$> sendMessage bob aliceId SMP.noMsgFlags "hello too"
    get bob ##> ("", aliceId, SENT $ baseId + 3)
    4 <- msgId <$> sendMessage bob aliceId SMP.noMsgFlags "message 1"
    get bob ##> ("", aliceId, SENT $ baseId + 4)
    get alice =##> \case ("", c, Msg "hello too") -> c == bobId; _ -> False
    ackMessageAsync alice "6" bobId (baseId + 3) Nothing
    inAnyOrder
      (get alice)
      [ \case ("6", _, OK) -> True; _ -> False,
        \case ("", c, Msg "message 1") -> c == bobId; _ -> False
      ]
    ackMessageAsync alice "7" bobId (baseId + 4) Nothing
    get alice =##> \case ("7", _, OK) -> True; _ -> False
    deleteConnectionAsync alice False bobId
    get alice =##> \case ("", "", DEL_RCVQS [(c, _, _, Nothing)]) -> c == bobId; _ -> False
    get alice =##> \case ("", "", DEL_CONNS [c]) -> c == bobId; _ -> False
    liftIO $ noMessages alice "nothing else should be delivered to alice"
  where
    msgId = subtract baseId

testSetConnShortLinkAsync :: HasTestEnv => (ASrvTransport, AStoreType) -> IO ()
testSetConnShortLinkAsync ps = withAgentClients2 $ \alice bob ->
  withSmpServerStoreLogOn ps testPort $ \_ -> runRight_ $ do
    let userData = UserLinkData "test user data"
        userCtData = UserContactData {direct = True, owners = [], relays = [], userData, ratchetKeys = Nothing}
        newLinkData = UserContactLinkData userCtData
    (cId, CCLink qInfo (Just shortLink)) <- A.createConnection alice NRMInteractive 1 True True SCMContact (Just newLinkData) Nothing IKPQOn False SMSubscribe
    -- verify initial link data
    (_, ContactLinkData _ userCtData', _) <- getConnShortLink bob 1 shortLink
    liftIO $ userCtData' `shouldBe` userCtData
    -- update link data async
    let updatedData = UserLinkData "updated user data"
        updatedCtData = UserContactData {direct = False, owners = [], relays = [], userData = updatedData, ratchetKeys = Nothing}
    setConnShortLinkAsync alice "1" cId (UserContactLinkData updatedCtData) Nothing
    ("1", cId', LINK shortLink' (UserContactLinkData updatedCtData')) <- get alice
    liftIO $ cId' `shouldBe` cId
    liftIO $ shortLink' `shouldBe` shortLink
    liftIO $ updatedCtData' `shouldBe` updatedCtData
    -- verify updated link data
    (_, ContactLinkData _ updatedCtData'', _) <- getConnShortLink bob 1 shortLink'
    liftIO $ updatedCtData'' `shouldBe` updatedCtData
    -- complete connection via contact address
    (aliceId, _) <- joinConnection bob 1 True qInfo "bob's connInfo" SMSubscribe
    ("", _, REQ invId _ "bob's connInfo") <- get alice
    (bobId, _) <- A.prepareConnectionToAccept alice 1 True invId PQSupportOn
    _ <- acceptContact alice 1 bobId True invId "alice's connInfo" PQSupportOn SMSubscribe
    ("", _, CONF confId _ "alice's connInfo") <- get bob
    allowConnection bob aliceId confId "bob's connInfo"
    get alice ##> ("", bobId, INFO "bob's connInfo")
    get alice ##> ("", bobId, CON)
    get bob ##> ("", aliceId, CON)

testGetConnShortLinkAsync :: HasTestEnv => (ASrvTransport, AStoreType) -> IO ()
testGetConnShortLinkAsync ps = withAgentClients2 $ \alice bob ->
  withSmpServerStoreLogOn ps testPort $ \_ -> runRight_ $ do
    let userData = UserLinkData "test user data"
        userCtData = UserContactData {direct = True, owners = [], relays = [], userData, ratchetKeys = Nothing}
        newLinkData = UserContactLinkData userCtData
    (_, CCLink qInfo (Just shortLink)) <- A.createConnection alice NRMInteractive 1 True True SCMContact (Just newLinkData) Nothing IKPQOn False SMSubscribe
    -- get link data async - creates new connection for bob
    newId <- getConnShortLinkAsync bob 1 "1" Nothing shortLink
    ("1", newId', LDATA FixedLinkData {linkConnReq = qInfo'} (ContactLinkData _ userCtData') connReq') <- get bob
    liftIO $ newId' `shouldBe` newId
    liftIO $ qInfo' `shouldBe` binaryConnReq qInfo
    liftIO $ userCtData' `shouldBe` userCtData
    -- join connection async using connId from getConnShortLinkAsync and the merged connReq from LDATA
    joinConnectionAsync bob "2" True newId True connReq' "bob's connInfo" PQSupportOn SMSubscribe
    let aliceId = newId
    ("2", aliceId', JOINED False) <- get bob
    liftIO $ aliceId' `shouldBe` aliceId
    -- complete connection
    ("", _, REQ invId _ "bob's connInfo") <- get alice
    (bobId, _) <- A.prepareConnectionToAccept alice 1 True invId PQSupportOn
    _ <- acceptContact alice 1 bobId True invId "alice's connInfo" PQSupportOn SMSubscribe
    ("", _, CONF confId _ "alice's connInfo") <- get bob
    allowConnection bob aliceId confId "bob's connInfo"
    get alice ##> ("", bobId, INFO "bob's connInfo")
    get alice ##> ("", bobId, CON)
    get bob ##> ("", aliceId, CON)

testAsyncCommandsRestore :: HasTestEnv => (ASrvTransport, AStoreType) -> IO ()
testAsyncCommandsRestore ps = do
  alice <- getSMPAgentClient' 1 agentCfg initAgentServers testDB
  bobId <- runRight $ do
    connId <- prepareConnectionToCreate alice 1 True SCMInvitation PQSupportOn
    createConnectionAsync alice "1" connId True SCMInvitation IKPQOn False SMSubscribe
    pure connId
  liftIO $ noMessages alice "alice doesn't receive INV because server is down"
  disposeAgentClient alice
  withAgent 2 agentCfg initAgentServers testDB $ \alice' ->
    withSmpServerStoreLogOn ps testPort $ \_ -> runRight_ $ do
      subscribeConnection alice' bobId
      get alice' =##> \case ("1", _, INV _) -> True; _ -> False
      pure ()

testAcceptContactAsync :: AgentClient -> AgentClient -> AgentMsgId -> IO ()
testAcceptContactAsync alice bob baseId =
  runRight_ $ do
    (_, qInfo) <- createConnection alice 1 True SCMContact Nothing SMSubscribe
    (aliceId, sqSecuredJoin) <- joinConnection bob 1 True qInfo "bob's connInfo" SMSubscribe
    liftIO $ sqSecuredJoin `shouldBe` False -- joining via contact address connection
    ("", _, REQ invId _ "bob's connInfo") <- get alice
    (bobId, _) <- prepareConnectionToAccept alice 1 True invId PQSupportOn
    acceptContactAsync alice "1" bobId True invId "alice's connInfo" PQSupportOn SMSubscribe
    get alice =##> \case ("1", c, JOINED sqSecured') -> c == bobId && sqSecured' == True; _ -> False
    ("", _, CONF confId _ "alice's connInfo") <- get bob
    allowConnection bob aliceId confId "bob's connInfo"
    get alice ##> ("", bobId, INFO "bob's connInfo")
    get alice ##> ("", bobId, CON)
    get bob ##> ("", aliceId, CON)
    -- message IDs 1 to 3 (or 1 to 4 in v1) get assigned to control messages, so first MSG is assigned ID 4
    1 <- msgId <$> sendMessage alice bobId SMP.noMsgFlags "hello"
    get alice ##> ("", bobId, SENT $ baseId + 1)
    2 <- msgId <$> sendMessage alice bobId SMP.noMsgFlags "how are you?"
    get alice ##> ("", bobId, SENT $ baseId + 2)
    get bob =##> \case ("", c, Msg "hello") -> c == aliceId; _ -> False
    ackMessage bob aliceId (baseId + 1) Nothing
    get bob =##> \case ("", c, Msg "how are you?") -> c == aliceId; _ -> False
    ackMessage bob aliceId (baseId + 2) Nothing
    3 <- msgId <$> sendMessage bob aliceId SMP.noMsgFlags "hello too"
    get bob ##> ("", aliceId, SENT $ baseId + 3)
    4 <- msgId <$> sendMessage bob aliceId SMP.noMsgFlags "message 1"
    get bob ##> ("", aliceId, SENT $ baseId + 4)
    get alice =##> \case ("", c, Msg "hello too") -> c == bobId; _ -> False
    ackMessage alice bobId (baseId + 3) Nothing
    get alice =##> \case ("", c, Msg "message 1") -> c == bobId; _ -> False
    ackMessage alice bobId (baseId + 4) Nothing
    suspendConnection alice bobId
    5 <- msgId <$> sendMessage bob aliceId SMP.noMsgFlags "message 2"
    get bob =##> \case ("", cId, MERR mId (SMP _ AUTH)) -> cId == aliceId && mId == (baseId + 5); _ -> False
    deleteConnection alice bobId
    liftIO $ noMessages alice "nothing else should be delivered to alice"
  where
    msgId = subtract baseId

testDeleteConnectionAsync :: HasTestEnv => (ASrvTransport, AStoreType) -> IO ()
testDeleteConnectionAsync ps =
  withAgent 1 agentCfg {initialCleanupDelay = 10000, cleanupInterval = 10000, deleteErrorCount = 3} initAgentServers testDB $ \a -> do
    connIds <- withSmpServerStoreLogOn ps testPort $ \_ -> runRight $ do
      (bId1, _inv) <- createConnection a 1 True SCMInvitation Nothing SMSubscribe
      (bId2, _inv) <- createConnection a 1 True SCMInvitation Nothing SMSubscribe
      (bId3, _inv) <- createConnection a 1 True SCMInvitation Nothing SMSubscribe
      pure ([bId1, bId2, bId3] :: [ConnId])
    runRight_ $ do
      nGet a =##> \case ("", "", DOWN {}) -> True; _ -> False
      deleteConnectionsAsync a False connIds
      let delOk = \case (c, _, _, Just (BROKER _ e)) -> c `elem` connIds && networkOrTimeoutError e; _ -> False
      get a =##> \case ("", "", DEL_RCVQS rs) -> length rs == 3 && all delOk rs; _ -> False
      get a =##> \case ("", "", DEL_CONNS cs) -> length cs == 3 && all (`elem` connIds) cs; _ -> False
      liftIO $ noMessages a "nothing else should be delivered to alice"

testWaitDeliveryNoPending :: HasTestEnv => (ASrvTransport, AStoreType) -> IO ()
testWaitDeliveryNoPending ps = withAgentClients2 $ \alice bob ->
  withSmpServerStoreLogOn ps testPort $ \_ -> runRight_ $ do
    (aliceId, bobId) <- makeConnection alice bob

    1 <- msgId <$> sendMessage alice bobId SMP.noMsgFlags "hello"
    get alice ##> ("", bobId, SENT $ baseId + 1)
    get bob =##> \case ("", c, Msg "hello") -> c == aliceId; _ -> False
    ackMessage bob aliceId (baseId + 1) Nothing

    2 <- msgId <$> sendMessage bob aliceId SMP.noMsgFlags "hello too"
    get bob ##> ("", aliceId, SENT $ baseId + 2)
    get alice =##> \case ("", c, Msg "hello too") -> c == bobId; _ -> False
    ackMessage alice bobId (baseId + 2) Nothing

    deleteConnectionsAsync alice True [bobId]
    get alice =##> \case ("", "", DEL_RCVQS [(cId, _, _, Nothing)]) -> cId == bobId; _ -> False
    get alice =##> \case ("", "", DEL_CONNS [cId]) -> cId == bobId; _ -> False

    3 <- msgId <$> sendMessage bob aliceId SMP.noMsgFlags "message 2"
    get bob =##> \case ("", cId, MERR mId (SMP _ AUTH)) -> cId == aliceId && mId == (baseId + 3); _ -> False

    liftIO $ noMessages alice "nothing else should be delivered to alice"
    liftIO $ noMessages bob "nothing else should be delivered to bob"
  where
    baseId = 1
    msgId = subtract baseId

testWaitDelivery :: HasTestEnv => (ASrvTransport, AStoreType) -> IO ()
testWaitDelivery ps =
  withAgent 1 agentCfg {initialCleanupDelay = 10000, cleanupInterval = 10000, deleteErrorCount = 3} initAgentServers testDB $ \alice ->
    withAgent 2 agentCfg initAgentServers testDB2 $ \bob -> do
      (aliceId, bobId) <- withSmpServerStoreLogOn ps testPort $ \_ -> runRight $ do
        (aliceId, bobId) <- makeConnection alice bob

        1 <- msgId <$> sendMessage alice bobId SMP.noMsgFlags "hello"
        get alice ##> ("", bobId, SENT $ baseId + 1)
        get bob =##> \case ("", c, Msg "hello") -> c == aliceId; _ -> False
        ackMessage bob aliceId (baseId + 1) Nothing

        2 <- msgId <$> sendMessage bob aliceId SMP.noMsgFlags "hello too"
        get bob ##> ("", aliceId, SENT $ baseId + 2)
        get alice =##> \case ("", c, Msg "hello too") -> c == bobId; _ -> False
        ackMessage alice bobId (baseId + 2) Nothing

        pure (aliceId, bobId)

      runRight_ $ do
        ("", "", DOWN _ _) <- nGet alice
        ("", "", DOWN _ _) <- nGet bob
        3 <- msgId <$> sendMessage alice bobId SMP.noMsgFlags "how are you?"
        4 <- msgId <$> sendMessage alice bobId SMP.noMsgFlags "message 1"
        deleteConnectionsAsync alice True [bobId]
        get alice =##> \case ("", "", DEL_RCVQS [(cId, _, _, Just (BROKER _ e))]) -> cId == bobId && networkOrTimeoutError e; _ -> False
        liftIO $ noMessages alice "nothing else should be delivered to alice"
        liftIO $ noMessages bob "nothing else should be delivered to bob"

      withSmpServerStoreLogOn ps testPort $ \_ -> runRight_ $ do
        get alice ##> ("", bobId, SENT $ baseId + 3)
        get alice ##> ("", bobId, SENT $ baseId + 4)
        get alice =##> \case ("", "", DEL_CONNS [cId]) -> cId == bobId; _ -> False

        liftIO $
          getInAnyOrder
            bob
            [ \case ("", "", AEvt SAENone (UP _ [cId])) -> cId == aliceId; _ -> False,
              \case ("", cId, AEvt SAEConn (Msg "how are you?")) -> cId == aliceId; _ -> False
            ]
        ackMessage bob aliceId (baseId + 3) Nothing
        get bob =##> \case ("", c, Msg "message 1") -> c == aliceId; _ -> False
        ackMessage bob aliceId (baseId + 4) Nothing

        -- queue wasn't deleted (DEL never reached server, see DEL_RCVQ with error), so bob can send message
        5 <- msgId <$> sendMessage bob aliceId SMP.noMsgFlags "message 2"
        get bob ##> ("", aliceId, SENT $ baseId + 5)

        liftIO $ noMessages alice "nothing else should be delivered to alice"
        liftIO $ noMessages bob "nothing else should be delivered to bob"
  where
    baseId = 1
    msgId = subtract baseId

testWaitDeliveryAUTHErr :: HasTestEnv => (ASrvTransport, AStoreType) -> IO ()
testWaitDeliveryAUTHErr ps =
  withAgent 1 agentCfg {initialCleanupDelay = 10000, cleanupInterval = 10000, deleteErrorCount = 3} initAgentServers testDB $ \alice ->
    withAgent 2 agentCfg initAgentServers testDB2 $ \bob -> do
      (_aliceId, bobId) <- withSmpServerStoreLogOn ps testPort $ \_ -> runRight $ do
        (aliceId, bobId) <- makeConnection alice bob

        1 <- msgId <$> sendMessage alice bobId SMP.noMsgFlags "hello"
        get alice ##> ("", bobId, SENT $ baseId + 1)
        get bob =##> \case ("", c, Msg "hello") -> c == aliceId; _ -> False
        ackMessage bob aliceId (baseId + 1) Nothing

        2 <- msgId <$> sendMessage bob aliceId SMP.noMsgFlags "hello too"
        get bob ##> ("", aliceId, SENT $ baseId + 2)
        get alice =##> \case ("", c, Msg "hello too") -> c == bobId; _ -> False
        ackMessage alice bobId (baseId + 2) Nothing

        deleteConnectionsAsync bob False [aliceId]
        get bob =##> \case ("", "", DEL_RCVQS [(cId, _, _, Nothing)]) -> cId == aliceId; _ -> False
        get bob =##> \case ("", "", DEL_CONNS [cId]) -> cId == aliceId; _ -> False

        pure (aliceId, bobId)

      runRight_ $ do
        ("", "", DOWN _ _) <- nGet alice
        3 <- msgId <$> sendMessage alice bobId SMP.noMsgFlags "how are you?"
        4 <- msgId <$> sendMessage alice bobId SMP.noMsgFlags "message 1"
        deleteConnectionsAsync alice True [bobId]
        get alice =##> \case ("", "", DEL_RCVQS [(cId, _, _, Just (BROKER _ e))]) -> cId == bobId && networkOrTimeoutError e; _ -> False
        liftIO $ noMessages alice "nothing else should be delivered to alice"
        liftIO $ noMessages bob "nothing else should be delivered to bob"

      withSmpServerStoreLogOn ps testPort $ \_ -> do
        get alice =##> \case ("", cId, MERR mId (SMP _ AUTH)) -> cId == bobId && mId == (baseId + 3); _ -> False
        get alice =##> \case ("", cId, MERR mId (SMP _ AUTH)) -> cId == bobId && mId == (baseId + 4); _ -> False
        get alice =##> \case ("", "", DEL_CONNS [cId]) -> cId == bobId; _ -> False

        liftIO $ noMessages alice "nothing else should be delivered to alice"
        liftIO $ noMessages bob "nothing else should be delivered to bob"
  where
    baseId = 1
    msgId = subtract baseId

testWaitDeliveryTimeout :: HasTestEnv => (ASrvTransport, AStoreType) -> IO ()
testWaitDeliveryTimeout ps = do
  aliceId <- withAgent 1 agentCfg {connDeleteDeliveryTimeout = 1, initialCleanupDelay = 10000, cleanupInterval = 10000, deleteErrorCount = 3} initAgentServers testDB $ \alice ->
    withAgent 2 agentCfg initAgentServers testDB2 $ \bob -> do
      (aliceId, bobId) <- withSmpServerStoreLogOn ps testPort $ \_ -> runRight $ do
        (aliceId, bobId) <- makeConnection alice bob

        1 <- msgId <$> sendMessage alice bobId SMP.noMsgFlags "hello"
        get alice ##> ("", bobId, SENT $ baseId + 1)
        get bob =##> \case ("", c, Msg "hello") -> c == aliceId; _ -> False
        ackMessage bob aliceId (baseId + 1) Nothing

        2 <- msgId <$> sendMessage bob aliceId SMP.noMsgFlags "hello too"
        get bob ##> ("", aliceId, SENT $ baseId + 2)
        get alice =##> \case ("", c, Msg "hello too") -> c == bobId; _ -> False
        ackMessage alice bobId (baseId + 2) Nothing

        pure (aliceId, bobId)

      runRight_ $ do
        ("", "", DOWN _ _) <- nGet alice
        ("", "", DOWN _ _) <- nGet bob
        3 <- msgId <$> sendMessage alice bobId SMP.noMsgFlags "how are you?"
        4 <- msgId <$> sendMessage alice bobId SMP.noMsgFlags "message 1"
        deleteConnectionsAsync alice True [bobId]
        get alice =##> \case ("", "", DEL_RCVQS [(cId, _, _, Just (BROKER _ e))]) -> cId == bobId && networkOrTimeoutError e; _ -> False
        get alice =##> \case ("", "", DEL_CONNS [cId]) -> cId == bobId; _ -> False
        liftIO $ noMessages alice "nothing else should be delivered to alice"
        liftIO $ noMessages bob "nothing else should be delivered to bob"

      liftIO $ threadDelay 100000
      pure aliceId

  withAgent 1 agentCfg {connDeleteDeliveryTimeout = 1, initialCleanupDelay = 10000, cleanupInterval = 10000, deleteErrorCount = 3} initAgentServers testDB $ \alice ->
    withAgent 2 agentCfg initAgentServers testDB2 $ \bob -> do
      withSmpServerStoreLogOn ps testPort $ \_ -> runRight_ $ do
        subscribeAllConnections alice False Nothing
        subscribeAllConnections bob False Nothing
        nGet bob =##> \case ("", "", UP _ [cId]) -> cId == aliceId; _ -> False
        liftIO $ noMessages alice "nothing else should be delivered to alice"
        liftIO $ noMessages bob "nothing else should be delivered to bob"
  where
    baseId = 1
    msgId = subtract baseId

testWaitDeliveryTimeout2 :: HasTestEnv => (ASrvTransport, AStoreType) -> IO ()
testWaitDeliveryTimeout2 ps =
  withAgent 1 agentCfg {connDeleteDeliveryTimeout = 2, messageRetryInterval = fastMessageRetryInterval, initialCleanupDelay = 10000, cleanupInterval = 10000, deleteErrorCount = 3} initAgentServers testDB $ \alice ->
    withAgent 2 agentCfg initAgentServers testDB2 $ \bob -> do
      (aliceId, bobId) <- withSmpServerStoreLogOn ps testPort $ \_ -> runRight $ do
        (aliceId, bobId) <- makeConnection alice bob

        1 <- msgId <$> sendMessage alice bobId SMP.noMsgFlags "hello"
        get alice ##> ("", bobId, SENT $ baseId + 1)
        get bob =##> \case ("", c, Msg "hello") -> c == aliceId; _ -> False
        ackMessage bob aliceId (baseId + 1) Nothing

        2 <- msgId <$> sendMessage bob aliceId SMP.noMsgFlags "hello too"
        get bob ##> ("", aliceId, SENT $ baseId + 2)
        get alice =##> \case ("", c, Msg "hello too") -> c == bobId; _ -> False
        ackMessage alice bobId (baseId + 2) Nothing

        pure (aliceId, bobId)

      runRight_ $ do
        ("", "", DOWN _ _) <- nGet alice
        ("", "", DOWN _ _) <- nGet bob
        3 <- msgId <$> sendMessage alice bobId SMP.noMsgFlags "how are you?"
        4 <- msgId <$> sendMessage alice bobId SMP.noMsgFlags "message 1"
        deleteConnectionsAsync alice True [bobId]
        get alice =##> \case ("", "", DEL_RCVQS [(cId, _, _, Just (BROKER _ e))]) -> cId == bobId && networkOrTimeoutError e; _ -> False
        get alice =##> \case ("", "", DEL_CONNS [cId]) -> cId == bobId; _ -> False
        liftIO $ noMessages alice "nothing else should be delivered to alice"
        liftIO $ noMessages bob "nothing else should be delivered to bob"

      withSmpServerStoreLogOn ps testPort $ \_ -> do
        get alice ##> ("", bobId, SENT $ baseId + 3)
        -- "message 1" not delivered

        liftIO $
          getInAnyOrder
            bob
            [ \case ("", "", AEvt SAENone (UP _ [cId])) -> cId == aliceId; _ -> False,
              \case ("", cId, AEvt SAEConn (Msg "how are you?")) -> cId == aliceId; _ -> False
            ]
        liftIO $ noMessages alice "nothing else should be delivered to alice"
        liftIO $ noMessages bob "nothing else should be delivered to bob"
  where
    baseId = 1
    msgId = subtract baseId

networkOrTimeoutError :: BrokerErrorType -> Bool
networkOrTimeoutError = \case
  TIMEOUT -> True
  NETWORK _ -> True
  _ -> False

testJoinConnectionAsyncReplyError :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testJoinConnectionAsyncReplyError ps@(t, ASType qsType _) = do
  let initAgentServersSrv2 = initAgentServers {smp = userServers [testSMPServer2]}
  withAgent 1 agentCfg initAgentServers testDB $ \a ->
    withAgent 2 agentCfg initAgentServersSrv2 testDB2 $ \b -> do
      (aId, bId) <- withSmpServerStoreLogOn ps testPort $ \_ -> runRight $ do
        bId <- prepareConnectionToCreate a 1 True SCMInvitation PQSupportOn
        createConnectionAsync a "1" bId True SCMInvitation IKPQOn False SMSubscribe
        ("1", bId', INV (ACR _ qInfo)) <- get a
        liftIO $ bId' `shouldBe` bId
        (aId, _) <- prepareConnectionToJoin b 1 True qInfo PQSupportOn
        joinConnectionAsync b "2" False aId True qInfo "bob's connInfo" PQSupportOn SMSubscribe
        liftIO $ threadDelay 500000
        ConnectionStats {rcvQueuesInfo = [], sndQueuesInfo = [SndQueueInfo {}]} <- getConnectionServers b aId
        pure (aId, bId)
      nGet a =##> \case ("", "", DOWN _ [c]) -> c == bId; _ -> False
      withSmpServerConfigOn t (cfgS2QS qsType) testPort2 $ \_ -> do
        confId <- withSmpServerStoreLogOn ps testPort $ \_ -> do
          -- both servers need to be online for connection to progress because of SKEY
          get b =##> \case ("2", c, JOINED sqSecured) -> c == aId && sqSecured; _ -> False
          confId <- pGet a >>= \case
            ("", "", AEvt _ (UP _ [_])) -> do
              ("", _, CONF confId _ "bob's connInfo") <- get a
              pure confId
            ("", _, AEvt _ (CONF confId _ "bob's connInfo")) -> do
              ("", "", UP _ [_]) <- nGet a
              pure confId
            r -> error $ "unexpected response " <> show r
          waitAck a bId
          pure confId
        nGet a =##> \case ("", "", DOWN _ [c]) -> c == bId; _ -> False
        runRight_ $ do
          allowConnectionAsync a "3" bId confId "alice's connInfo"
          get a ##> ("3", bId, OK)
          get a ##> ("", bId, CON)
          liftIO $ threadDelay 500000
          ConnectionStats {rcvQueuesInfo = [RcvQueueInfo {}], sndQueuesInfo = [SndQueueInfo {}]} <- getConnectionServers b aId
          pure ()
        withSmpServerStoreLogOn ps testPort $ \_ -> runRight_ $ do
          nGet a =##> \case ("", "", UP _ [c]) -> c == bId; _ -> False
          get b ##> ("", aId, INFO "alice's connInfo")
          get b ##> ("", aId, CON)
          exchangeGreetings a bId b aId

testUsers :: HasTestEnv => IO ()
testUsers =
  withAgentClients2 $ \a b -> runRight_ $ do
    (aId, bId) <- makeConnection a b
    exchangeGreetings a bId b aId
    auId <- createUser a False [noAuthSrvCfg testSMPServer] [noAuthSrvCfg testXFTPServer]
    (aId', bId') <- makeConnectionForUsers a auId b 1
    exchangeGreetings a bId' b aId'
    deleteUser a auId True
    get a =##> \case ("", "", DEL_RCVQS [(c, _, _, Nothing)]) -> c == bId'; _ -> False
    get a =##> \case ("", "", DEL_CONNS [c]) -> c == bId'; _ -> False
    nGet a =##> \case ("", "", DEL_USER u) -> u == auId; _ -> False
    exchangeGreetingsMsgId 4 a bId b aId
    liftIO $ noMessages a "nothing else should be delivered to alice"

testDeleteUserQuietly :: HasTestEnv => IO ()
testDeleteUserQuietly =
  withAgentClients2 $ \a b -> runRight_ $ do
    (aId, bId) <- makeConnection a b
    exchangeGreetings a bId b aId
    auId <- createUser a False [noAuthSrvCfg testSMPServer] [noAuthSrvCfg testXFTPServer]
    (aId', bId') <- makeConnectionForUsers a auId b 1
    exchangeGreetings a bId' b aId'
    deleteUser a auId False
    exchangeGreetingsMsgId 4 a bId b aId
    liftIO $ noMessages a "nothing else should be delivered to alice"

testUsersNoServer :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testUsersNoServer ps = withAgentClientsCfg2 aCfg agentCfg $ \a b -> do
  (aId, bId, auId, _aId', bId') <- withSmpServerStoreLogOn ps testPort $ \_ -> runRight $ do
    (aId, bId) <- makeConnection a b
    exchangeGreetings a bId b aId
    auId <- createUser a False [noAuthSrvCfg testSMPServer] [noAuthSrvCfg testXFTPServer]
    (aId', bId') <- makeConnectionForUsers a auId b 1
    exchangeGreetings a bId' b aId'
    pure (aId, bId, auId, aId', bId')
  nGet a =##> \case ("", "", DOWN _ [c]) -> c == bId || c == bId'; _ -> False
  nGet a =##> \case ("", "", DOWN _ [c]) -> c == bId || c == bId'; _ -> False
  nGet b =##> \case ("", "", DOWN _ cs) -> length cs == 2; _ -> False
  runRight_ $ do
    deleteUser a auId True
    get a =##> \case ("", "", DEL_RCVQS [(c, _, _, Just (BROKER _ e))]) -> c == bId' && networkOrTimeoutError e;; _ -> False
    get a =##> \case ("", "", DEL_CONNS [c]) -> c == bId'; _ -> False
    nGet a =##> \case ("", "", DEL_USER u) -> u == auId; _ -> False
    liftIO $ noMessages a "nothing else should be delivered to alice"
  withSmpServerStoreLogOn ps testPort $ \_ -> runRight_ $ do
    nGet a =##> \case ("", "", UP _ [c]) -> c == bId; _ -> False
    nGet b =##> \case ("", "", UP _ cs) -> length cs == 2; _ -> False
    exchangeGreetingsMsgId 4 a bId b aId
  where
    aCfg = agentCfg {initialCleanupDelay = 10000, cleanupInterval = 10000, deleteErrorCount = 3}

-- fast rotation runs at agent version 8+; these tests pin to v7 to exercise the QKEY/QUSE slow path and switch abort
agentCfgV7 :: HasTestEnv => AgentConfig
agentCfgV7 = agentCfg {smpAgentVRange = mkVersionRange 6 7}

testSwitchConnection :: HasTestEnv => InitialAgentServers -> IO ()
testSwitchConnection servers =
  withAgentClientsCfgServers2 agentCfgV7 agentCfgV7 servers $ \a b -> runRight_ $ do
    (aId, bId) <- makeConnection a b
    exchangeGreetings a bId b aId
    testFullSwitch a bId b aId 8
    testFullSwitch a bId b aId 14

testFullSwitch :: AgentClient -> ByteString -> AgentClient -> ByteString -> Int64 -> ExceptT AgentErrorType IO ()
testFullSwitch a bId b aId msgId = do
  stats <- switchConnectionAsync a "" bId
  liftIO $ rcvSwchStatuses' stats `shouldMatchList` [Just RSSwitchStarted]
  switchComplete a bId b aId
  exchangeGreetingsMsgId msgId a bId b aId

switchComplete :: AgentClient -> ByteString -> AgentClient -> ByteString -> ExceptT AgentErrorType IO ()
switchComplete a bId b aId = do
  phaseRcv a bId SPStarted [Just RSSendingQADD, Nothing]
  phaseSnd b aId SPStarted [Just SSSendingQKEY, Nothing]
  phaseSnd b aId SPConfirmed [Just SSSendingQKEY, Nothing]
  phaseRcv a bId SPConfirmed [Just RSSendingQADD, Nothing]
  phaseRcv a bId SPSecured [Just RSSendingQUSE, Nothing]
  phaseSnd b aId SPSecured [Just SSSendingQTEST, Nothing]
  phaseSnd b aId SPCompleted [Nothing]
  phaseRcv a bId SPCompleted [Nothing]

testFastSwitchConnection :: HasTestEnv => InitialAgentServers -> IO ()
testFastSwitchConnection servers =
  withAgentClientsCfgServers2 agentCfg agentCfg servers $ \a b -> runRight_ $ do
    (aId, bId) <- makeConnection a b
    exchangeGreetings a bId b aId
    stats <- switchConnectionAsync a "" bId
    liftIO $ rcvSwchStatuses' stats `shouldMatchList` [Just RSSwitchStarted]
    fastSwitchComplete a bId b aId
    exchangeGreetingsMsgId 6 a bId b aId

fastSwitchComplete :: AgentClient -> ByteString -> AgentClient -> ByteString -> ExceptT AgentErrorType IO ()
fastSwitchComplete a bId b aId = do
  phaseRcv a bId SPStarted [Just RSSendingQADD, Nothing]
  phaseSnd b aId SPStarted [Just SSSecuringQueue, Nothing]
  phaseSnd b aId SPSecured [Just SSSendingQEND, Nothing]
  get a >>= \case
    ("", c, SWITCH QDRcv SPConfirmed stats) | c == bId -> do
      liftIO $ rcvSwchStatuses' stats `shouldMatchList` [Just RSSendingQADD, Nothing]
      phaseRcv a bId SPCompleted [Nothing]
    ("", c, SWITCH QDRcv SPCompleted stats) | c == bId -> do
      liftIO $ rcvSwchStatuses' stats `shouldMatchList` [Nothing]
      phaseRcv a bId SPConfirmed [Nothing]
    r -> error $ "unexpected event: " <> show r
  phaseSnd b aId SPCompleted [Nothing]

-- A's old receive queue is on server1 (stopped after the connection is set up); B's queue and the new queue are on server2.
-- Fast rotation completes over the live server: B secures the new queue and sends the confirmation and QEND on it,
-- so the recipient moves to it and removes the old queue without the old server.
testFastSwitchDeadOldServer :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testFastSwitchDeadOldServer ps@(t, ASType qsType _) = do
  let bServers = initAgentServers {smp = userServers [testSMPServer2]}
  withSmpServerConfigOn t (cfgS2QS qsType) testPort2 $ \_ ->
    withAgent 1 aCfg initAgentServers testDB $ \a ->
      withAgent 2 agentCfg bServers testDB2 $ \b -> do
        (aId, bId) <- withSmpServerStoreLogOn ps testPort $ \_ -> runRight $ do
          (aId, bId) <- makeConnection a b
          exchangeGreetings a bId b aId
          -- create the rotated queue on the live server
          liftIO $ setProtocolServers a 1 [noAuthSrvCfg testSMPServer2]
          pure (aId, bId)
        nGet a =##> \case ("", "", DOWN _ cs) -> bId `elem` cs; _ -> False
        runRight_ $ do
          -- a message queued while the old server is down must survive the rotation and arrive on the new queue
          _ <- sendMessage b aId SMP.noMsgFlags "queued while down"
          _ <- switchConnectionAsync a "" bId
          queuedReceived <- drainSwitchCompletedRcvMsg a bId "queued while down"
          liftIO $ queuedReceived `shouldBe` True
          drainSwitchCompleted b aId QDSnd
          waitOneRcvQueue a bId
          exchangeGreetingsMsgId 7 a bId b aId
  where
    aCfg = agentCfg {initialCleanupDelay = 10000, cleanupInterval = 10000, deleteErrorCount = 3}

-- drains switch and network events until the connection reports SPCompleted in the given direction,
-- tolerating DOWN/UP and intermediate phases (the old server is stopped mid-rotation)
drainSwitchCompleted :: AgentClient -> ByteString -> QueueDirection -> ExceptT AgentErrorType IO ()
drainSwitchCompleted c connId d =
  pGet c >>= \case
    (_, connId', AEvt SAEConn (SWITCH d' SPCompleted _)) | connId' == connId && d' == d -> pure ()
    _ -> drainSwitchCompleted c connId d

-- like drainSwitchCompleted for QDRcv, additionally acking and reporting a message matching the body seen while draining
drainSwitchCompletedRcvMsg :: AgentClient -> ByteString -> MsgBody -> ExceptT AgentErrorType IO Bool
drainSwitchCompletedRcvMsg c connId body = go False
  where
    go seen =
      pGet c >>= \case
        (_, connId', AEvt SAEConn (SWITCH QDRcv SPCompleted _)) | connId' == connId -> pure seen
        (_, connId', AEvt SAEConn (Msg' mId _ body')) | connId' == connId && body' == body -> ackMessage c connId' mId Nothing >> go True
        _ -> go seen

testFastSwitchDrainOldQueue :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testFastSwitchDrainOldQueue ps =
  withSmpServers2 ps $ withAgentClients2 $ \a b -> runRight_ $ do
    (aId, bId, aM1Id) <- endSwitchOnNewQueue a b
    ackMessage a bId aM1Id Nothing
    drainOldQueue a bId b aId

testFastSwitchDrainOldQueueRestart :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testFastSwitchDrainOldQueueRestart ps =
  withSmpServers2 ps $
    withAgent 2 agentCfg initAgentServers testDB2 $ \b -> do
      (aId, bId, _) <- withAgent 1 agentCfg initAgentServers testDB $ \a -> runRight $ endSwitchOnNewQueue a b
      withAgent 1 agentCfg initAgentServers testDB $ \a -> runRight_ $ do
        subscribeConnection a bId
        drainOldQueue a bId b aId

endSwitchOnNewQueue :: (HasCallStack, HasTestEnv) => AgentClient -> AgentClient -> ExceptT AgentErrorType IO (ConnId, ConnId, AgentMsgId)
endSwitchOnNewQueue a b = do
  (aId, bId) <- makeConnection a b
  exchangeGreetings a bId b aId
  liftIO $ setProtocolServers a 1 [noAuthSrvCfg testSMPServer2]
  m1Id <- sendMessage b aId SMP.noMsgFlags "m1"
  get b ##> ("", aId, SENT m1Id)
  ("", c, Msg' aM1Id _ "m1") <- get a
  liftIO $ c `shouldBe` bId
  m2Id <- sendMessage b aId SMP.noMsgFlags "m2"
  get b ##> ("", aId, SENT m2Id)
  _ <- switchConnectionAsync a "" bId
  fastSwitchComplete a bId b aId
  stats <- getConnectionServers a bId
  liftIO $ rcvSwchStatuses' stats `shouldMatchList` [Nothing, Just RSReceivedQEND]
  pure (aId, bId, aM1Id)

drainOldQueue :: HasCallStack => AgentClient -> ConnId -> AgentClient -> ConnId -> ExceptT AgentErrorType IO ()
drainOldQueue a bId b aId = do
  ("", c, MSG MsgMeta {recipient = (aM2Id, _)} _ "m2") <- get a
  liftIO $ c `shouldBe` bId
  ackMessage a bId aM2Id Nothing
  waitOneRcvQueue a bId
  bMsgId <- sendMessage b aId SMP.noMsgFlags "hello"
  get b ##> ("", aId, SENT bMsgId)
  ("", c', MSG MsgMeta {recipient = (aMsgId, _)} _ "hello") <- get a
  liftIO $ c' `shouldBe` bId
  ackMessage a bId aMsgId Nothing
  aMsgId' <- sendMessage a bId SMP.noMsgFlags "hello too"
  get a ##> ("", bId, SENT aMsgId')
  ("", c'', MSG MsgMeta {recipient = (bMsgId', _)} _ "hello too") <- get b
  liftIO $ c'' `shouldBe` aId
  ackMessage b aId bMsgId' Nothing
  liftIO $ noMessages a "nothing else should be delivered to alice"
  liftIO $ noMessages b "nothing else should be delivered to bob"

waitOneRcvQueue :: HasCallStack => AgentClient -> ConnId -> ExceptT AgentErrorType IO ()
waitOneRcvQueue c connId = go (300 :: Int)
  where
    go n = do
      stats <- getConnectionServers c connId
      case rcvSwchStatuses' stats of
        [Nothing] -> pure ()
        statuses
          | n > 0 -> liftIO (threadDelay 100000) >> go (n - 1)
          | otherwise -> liftIO $ expectationFailure $ "old receive queue was not deleted: " <> show statuses

phaseRcv :: AgentClient -> ByteString -> SwitchPhase -> [Maybe RcvSwitchStatus] -> ExceptT AgentErrorType IO ()
phaseRcv c connId p swchStatuses = phase c connId QDRcv p (\stats -> rcvSwchStatuses' stats `shouldMatchList` swchStatuses)

rcvSwchStatuses' :: ConnectionStats -> [Maybe RcvSwitchStatus]
rcvSwchStatuses' ConnectionStats {rcvQueuesInfo} = map (\RcvQueueInfo {rcvSwitchStatus} -> rcvSwitchStatus) rcvQueuesInfo

phaseSnd :: AgentClient -> ByteString -> SwitchPhase -> [Maybe SndSwitchStatus] -> ExceptT AgentErrorType IO ()
phaseSnd c connId p swchStatuses = phase c connId QDSnd p (\stats -> sndSwchStatuses' stats `shouldMatchList` swchStatuses)

sndSwchStatuses' :: ConnectionStats -> [Maybe SndSwitchStatus]
sndSwchStatuses' ConnectionStats {sndQueuesInfo} = map (\SndQueueInfo {sndSwitchStatus} -> sndSwitchStatus) sndQueuesInfo

phase :: AgentClient -> ByteString -> QueueDirection -> SwitchPhase -> (ConnectionStats -> Expectation) -> ExceptT AgentErrorType IO ()
phase c connId d p statsExpectation =
  get c >>= \(_, connId', msg) -> do
    liftIO $ connId `shouldBe` connId'
    case msg of
      SWITCH d' p' stats -> liftIO $ do
        d `shouldBe` d'
        p `shouldBe` p'
        statsExpectation stats
      ERR (AGENT A_DUPLICATE {}) -> phase c connId d p statsExpectation
      r -> do
        liftIO . putStrLn $ "expected: " <> show p <> ", received: " <> show r
        SWITCH {} <- pure r
        pure ()

testSwitchAsync :: (HasCallStack, HasTestEnv) => InitialAgentServers -> IO ()
testSwitchAsync servers = do
  (aId, bId) <- withA $ \a -> withB $ \b -> runRight $ do
    (aId, bId) <- makeConnection a b
    exchangeGreetings a bId b aId
    pure (aId, bId)
  let withA' = sessionSubscribe withA [bId]
      withB' = sessionSubscribe withB [aId]
  withA' $ \a -> do
    stats <- switchConnectionAsync a "" bId
    liftIO $ rcvSwchStatuses' stats `shouldMatchList` [Just RSSwitchStarted]
    phaseRcv a bId SPStarted [Just RSSendingQADD, Nothing]
  withB' $ \b -> do
    phaseSnd b aId SPStarted [Just SSSendingQKEY, Nothing]
    phaseSnd b aId SPConfirmed [Just SSSendingQKEY, Nothing]
  withA' $ \a -> do
    phaseRcv a bId SPConfirmed [Just RSSendingQADD, Nothing]
    phaseRcv a bId SPSecured [Just RSSendingQUSE, Nothing]
  withB' $ \b -> do
    phaseSnd b aId SPSecured [Just SSSendingQTEST, Nothing]
    phaseSnd b aId SPCompleted [Nothing]
  withA' $ \a -> phaseRcv a bId SPCompleted [Nothing]
  withA $ \a -> withB $ \b -> runRight_ $ do
    subscribeConnection a bId
    subscribeConnection b aId
    exchangeGreetingsMsgId 8 a bId b aId
    testFullSwitch a bId b aId 14
  where
    withA :: (AgentClient -> IO a) -> IO a
    withA = withAgent 1 agentCfgV7 servers testDB
    withB :: (AgentClient -> IO a) -> IO a
    withB = withAgent 2 agentCfgV7 servers testDB2

withAgent :: HasCallStack => Int -> AgentConfig -> InitialAgentServers -> String -> (HasCallStack => AgentClient -> IO a) -> IO a
withAgent clientId cfg' servers dbPath = bracket (getSMPAgentClient' clientId cfg' servers dbPath) (\a -> disposeAgentClient a >> threadDelay 100000)

sessionSubscribe :: (forall a. (AgentClient -> IO a) -> IO a) -> [ConnId] -> (AgentClient -> ExceptT AgentErrorType IO ()) -> IO ()
sessionSubscribe withC connIds a =
  withC $ \c -> runRight_ $ do
    void $ subscribeConnections c connIds
    r <- a c
    liftIO $ threadDelay 500000
    liftIO $ noMessages c "nothing else should be delivered"
    pure r

testSwitchDelete :: HasTestEnv => InitialAgentServers -> IO ()
testSwitchDelete servers =
  withAgentClientsCfgServers2 agentCfgV7 agentCfgV7 servers $ \a b -> runRight_ $ do
    (aId, bId) <- makeConnection a b
    exchangeGreetings a bId b aId
    liftIO $ disposeAgentClient b
    stats <- switchConnectionAsync a "" bId
    liftIO $ rcvSwchStatuses' stats `shouldMatchList` [Just RSSwitchStarted]
    phaseRcv a bId SPStarted [Just RSSendingQADD, Nothing]
    deleteConnectionAsync a False bId
    get a =##> \case ("", "", DEL_RCVQS [(c, _, _, Nothing), (c', _, _, Nothing)]) -> c == bId && c' == bId; _ -> False
    get a =##> \case ("", "", DEL_CONNS [c]) -> c == bId; _ -> False
    liftIO $ noMessages a "nothing else should be delivered to alice"

testAbortSwitchStarted :: (HasCallStack, HasTestEnv) => InitialAgentServers -> IO ()
testAbortSwitchStarted servers = do
  (aId, bId) <- withA $ \a -> withB $ \b -> runRight $ do
    (aId, bId) <- makeConnection a b
    exchangeGreetings a bId b aId
    pure (aId, bId)
  let withA' = sessionSubscribe withA [bId]
      withB' = sessionSubscribe withB [aId]
  withA' $ \a -> do
    stats <- switchConnectionAsync a "" bId
    liftIO $ rcvSwchStatuses' stats `shouldMatchList` [Just RSSwitchStarted]
    phaseRcv a bId SPStarted [Just RSSendingQADD, Nothing]
    -- repeat switch is prohibited
    Left A.CMD {cmdErr = PROHIBITED} <- liftIO . runExceptT $ switchConnectionAsync a "" bId
    -- abort current switch
    stats' <- abortConnectionSwitch a bId
    liftIO $ rcvSwchStatuses' stats' `shouldMatchList` [Nothing]
  withB' $ \b -> do
    phaseSnd b aId SPStarted [Just SSSendingQKEY, Nothing]
    phaseSnd b aId SPConfirmed [Just SSSendingQKEY, Nothing]
  withA' $ \a -> do
    get a ##> ("", bId, ERR (AGENT {agentErr = A_QUEUE {queueErr = "QKEY: queue address not found in connection"}}))
    -- repeat switch
    stats <- switchConnectionAsync a "" bId
    liftIO $ rcvSwchStatuses' stats `shouldMatchList` [Just RSSwitchStarted]
    phaseRcv a bId SPStarted [Just RSSendingQADD, Nothing]
  withA $ \a -> withB $ \b -> runRight_ $ do
    subscribeConnection a bId
    subscribeConnection b aId

    phaseSnd b aId SPStarted [Just SSSendingQKEY, Nothing]
    phaseSnd b aId SPConfirmed [Just SSSendingQKEY, Nothing]

    phaseRcv a bId SPConfirmed [Just RSSendingQADD, Nothing]
    phaseRcv a bId SPSecured [Just RSSendingQUSE, Nothing]

    phaseSnd b aId SPSecured [Just SSSendingQTEST, Nothing]
    phaseSnd b aId SPCompleted [Nothing]

    phaseRcv a bId SPCompleted [Nothing]

    exchangeGreetingsMsgId 10 a bId b aId

    testFullSwitch a bId b aId 16
  where
    withA :: (AgentClient -> IO a) -> IO a
    withA = withAgent 1 agentCfgV7 servers testDB
    withB :: (AgentClient -> IO a) -> IO a
    withB = withAgent 2 agentCfgV7 servers testDB2

testAbortSwitchStartedReinitiate :: (HasCallStack, HasTestEnv) => InitialAgentServers -> IO ()
testAbortSwitchStartedReinitiate servers = do
  (aId, bId) <- withA $ \a -> withB $ \b -> runRight $ do
    (aId, bId) <- makeConnection a b
    exchangeGreetings a bId b aId
    pure (aId, bId)
  let withA' = sessionSubscribe withA [bId]
      withB' = sessionSubscribe withB [aId]
  withA' $ \a -> do
    stats <- switchConnectionAsync a "" bId
    liftIO $ rcvSwchStatuses' stats `shouldMatchList` [Just RSSwitchStarted]
    phaseRcv a bId SPStarted [Just RSSendingQADD, Nothing]
    -- abort current switch
    stats' <- abortConnectionSwitch a bId
    liftIO $ rcvSwchStatuses' stats' `shouldMatchList` [Nothing]
    -- repeat switch
    stats'' <- switchConnectionAsync a "" bId
    liftIO $ rcvSwchStatuses' stats'' `shouldMatchList` [Just RSSwitchStarted]
    phaseRcv a bId SPStarted [Just RSSendingQADD, Nothing]
  withB' $ \b -> do
    phaseSnd b aId SPStarted [Just SSSendingQKEY, Nothing]
    liftIO . getInAnyOrder b $
      [ switchPhaseSndP aId SPStarted [Just SSSendingQKEY, Nothing],
        switchPhaseSndP aId SPConfirmed [Just SSSendingQKEY, Nothing]
      ]
    phaseSnd b aId SPConfirmed [Just SSSendingQKEY, Nothing]
  withA $ \a -> withB $ \b -> runRight_ $ do
    subscribeConnection a bId
    subscribeConnection b aId

    liftIO . getInAnyOrder a $
      [ errQueueNotFoundP bId,
        switchPhaseRcvP bId SPConfirmed [Just RSSendingQADD, Nothing]
      ]

    phaseRcv a bId SPSecured [Just RSSendingQUSE, Nothing]

    phaseSnd b aId SPSecured [Just SSSendingQTEST, Nothing]
    phaseSnd b aId SPCompleted [Nothing]

    phaseRcv a bId SPCompleted [Nothing]

    exchangeGreetingsMsgId 10 a bId b aId

    testFullSwitch a bId b aId 16
  where
    withA :: (AgentClient -> IO a) -> IO a
    withA = withAgent 1 agentCfgV7 servers testDB
    withB :: (AgentClient -> IO a) -> IO a
    withB = withAgent 2 agentCfgV7 servers testDB2

switchPhaseRcvP :: ConnId -> SwitchPhase -> [Maybe RcvSwitchStatus] -> ATransmission -> Bool
switchPhaseRcvP cId sphase swchStatuses = switchPhaseP cId QDRcv sphase (\stats -> rcvSwchStatuses' stats == swchStatuses)

switchPhaseSndP :: ConnId -> SwitchPhase -> [Maybe SndSwitchStatus] -> ATransmission -> Bool
switchPhaseSndP cId sphase swchStatuses = switchPhaseP cId QDSnd sphase (\stats -> sndSwchStatuses' stats == swchStatuses)

switchPhaseP :: ConnId -> QueueDirection -> SwitchPhase -> (ConnectionStats -> Bool) -> ATransmission -> Bool
switchPhaseP cId qd sphase statsP = \case
  (_, cId', AEvt SAEConn (SWITCH qd' sphase' stats)) -> cId' == cId && qd' == qd && sphase' == sphase && statsP stats
  _ -> False

errQueueNotFoundP :: ConnId -> ATransmission -> Bool
errQueueNotFoundP cId = \case
  (_, cId', AEvt SAEConn (ERR AGENT {agentErr = A_QUEUE {queueErr = "QKEY: queue address not found in connection"}})) -> cId' == cId
  _ -> False

testCannotAbortSwitchSecured :: (HasCallStack, HasTestEnv) => InitialAgentServers -> IO ()
testCannotAbortSwitchSecured servers = do
  (aId, bId) <- withA $ \a -> withB $ \b -> runRight $ do
    (aId, bId) <- makeConnection a b
    exchangeGreetings a bId b aId
    pure (aId, bId)
  let withA' = sessionSubscribe withA [bId]
      withB' = sessionSubscribe withB [aId]
  withA' $ \a -> do
    stats <- switchConnectionAsync a "" bId
    liftIO $ rcvSwchStatuses' stats `shouldMatchList` [Just RSSwitchStarted]
    phaseRcv a bId SPStarted [Just RSSendingQADD, Nothing]
  withB' $ \b -> do
    phaseSnd b aId SPStarted [Just SSSendingQKEY, Nothing]
    phaseSnd b aId SPConfirmed [Just SSSendingQKEY, Nothing]
  withA' $ \a -> do
    phaseRcv a bId SPConfirmed [Just RSSendingQADD, Nothing]
    phaseRcv a bId SPSecured [Just RSSendingQUSE, Nothing]
    Left A.CMD {cmdErr = PROHIBITED} <- liftIO . runExceptT $ abortConnectionSwitch a bId
    pure ()
  withA $ \a -> withB $ \b -> runRight_ $ do
    subscribeConnection a bId
    subscribeConnection b aId

    phaseSnd b aId SPSecured [Just SSSendingQTEST, Nothing]
    phaseSnd b aId SPCompleted [Nothing]

    phaseRcv a bId SPCompleted [Nothing]

    exchangeGreetingsMsgId 8 a bId b aId

    testFullSwitch a bId b aId 14
  where
    withA :: (AgentClient -> IO a) -> IO a
    withA = withAgent 1 agentCfgV7 servers testDB
    withB :: (AgentClient -> IO a) -> IO a
    withB = withAgent 2 agentCfgV7 servers testDB2

testSwitch2Connections :: (HasCallStack, HasTestEnv) => InitialAgentServers -> IO ()
testSwitch2Connections servers = do
  (aId1, bId1, aId2, bId2) <- withA $ \a -> withB $ \b -> runRight $ do
    (aId1, bId1) <- makeConnection a b
    exchangeGreetings a bId1 b aId1
    (aId2, bId2) <- makeConnection a b
    exchangeGreetings a bId2 b aId2
    pure (aId1, bId1, aId2, bId2)
  let withA' = sessionSubscribe withA [bId1, bId2]
      withB' = sessionSubscribe withB [aId1, aId2]
  withA' $ \a -> do
    stats1 <- switchConnectionAsync a "" bId1
    liftIO $ rcvSwchStatuses' stats1 `shouldMatchList` [Just RSSwitchStarted]
    phaseRcv a bId1 SPStarted [Just RSSendingQADD, Nothing]
    stats2 <- switchConnectionAsync a "" bId2
    liftIO $ rcvSwchStatuses' stats2 `shouldMatchList` [Just RSSwitchStarted]
    phaseRcv a bId2 SPStarted [Just RSSendingQADD, Nothing]
  withB' $ \b -> do
    liftIO . getInAnyOrder b $
      [ switchPhaseSndP aId1 SPStarted [Just SSSendingQKEY, Nothing],
        switchPhaseSndP aId1 SPConfirmed [Just SSSendingQKEY, Nothing],
        switchPhaseSndP aId2 SPStarted [Just SSSendingQKEY, Nothing],
        switchPhaseSndP aId2 SPConfirmed [Just SSSendingQKEY, Nothing]
      ]
  withA' $ \a -> do
    liftIO . getInAnyOrder a $
      [ switchPhaseRcvP bId1 SPConfirmed [Just RSSendingQADD, Nothing],
        switchPhaseRcvP bId1 SPSecured [Just RSSendingQUSE, Nothing],
        switchPhaseRcvP bId2 SPConfirmed [Just RSSendingQADD, Nothing],
        switchPhaseRcvP bId2 SPSecured [Just RSSendingQUSE, Nothing]
      ]
  withB' $ \b -> do
    liftIO . getInAnyOrder b $
      [ switchPhaseSndP aId1 SPSecured [Just SSSendingQTEST, Nothing],
        switchPhaseSndP aId1 SPCompleted [Nothing],
        switchPhaseSndP aId2 SPSecured [Just SSSendingQTEST, Nothing],
        switchPhaseSndP aId2 SPCompleted [Nothing]
      ]
  withA' $ \a -> do
    liftIO . getInAnyOrder a $
      [ switchPhaseRcvP bId1 SPCompleted [Nothing],
        switchPhaseRcvP bId2 SPCompleted [Nothing]
      ]
  withA $ \a -> withB $ \b -> runRight_ $ do
    void $ subscribeConnections a [bId1, bId2]
    void $ subscribeConnections b [aId1, aId2]

    exchangeGreetingsMsgId 8 a bId1 b aId1
    exchangeGreetingsMsgId 8 a bId2 b aId2

    testFullSwitch a bId1 b aId1 14
    testFullSwitch a bId2 b aId2 14
  where
    withA :: (AgentClient -> IO a) -> IO a
    withA = withAgent 1 agentCfgV7 servers testDB
    withB :: (AgentClient -> IO a) -> IO a
    withB = withAgent 2 agentCfgV7 servers testDB2

testSwitch2ConnectionsAbort1 :: (HasCallStack, HasTestEnv) => InitialAgentServers -> IO ()
testSwitch2ConnectionsAbort1 servers = do
  (aId1, bId1, aId2, bId2) <- withA $ \a -> withB $ \b -> runRight $ do
    (aId1, bId1) <- makeConnection a b
    exchangeGreetings a bId1 b aId1
    (aId2, bId2) <- makeConnection a b
    exchangeGreetings a bId2 b aId2
    pure (aId1, bId1, aId2, bId2)
  let withA' = sessionSubscribe withA [bId1, bId2]
      withB' = sessionSubscribe withB [aId1, aId2]
  withA' $ \a -> do
    stats1 <- switchConnectionAsync a "" bId1
    liftIO $ rcvSwchStatuses' stats1 `shouldMatchList` [Just RSSwitchStarted]
    phaseRcv a bId1 SPStarted [Just RSSendingQADD, Nothing]
    stats2 <- switchConnectionAsync a "" bId2
    liftIO $ rcvSwchStatuses' stats2 `shouldMatchList` [Just RSSwitchStarted]
    phaseRcv a bId2 SPStarted [Just RSSendingQADD, Nothing]
    -- abort switch of second connection
    stats2' <- abortConnectionSwitch a bId2
    liftIO $ rcvSwchStatuses' stats2' `shouldMatchList` [Nothing]
  withB' $ \b -> do
    liftIO . getInAnyOrder b $
      [ switchPhaseSndP aId1 SPStarted [Just SSSendingQKEY, Nothing],
        switchPhaseSndP aId1 SPConfirmed [Just SSSendingQKEY, Nothing],
        switchPhaseSndP aId2 SPStarted [Just SSSendingQKEY, Nothing],
        switchPhaseSndP aId2 SPConfirmed [Just SSSendingQKEY, Nothing]
      ]
  withA' $ \a -> do
    liftIO . getInAnyOrder a $
      [ switchPhaseRcvP bId1 SPConfirmed [Just RSSendingQADD, Nothing],
        switchPhaseRcvP bId1 SPSecured [Just RSSendingQUSE, Nothing],
        errQueueNotFoundP bId2
      ]
  withA $ \a -> withB $ \b -> runRight_ $ do
    void $ subscribeConnections a [bId1, bId2]
    void $ subscribeConnections b [aId1, aId2]

    phaseSnd b aId1 SPSecured [Just SSSendingQTEST, Nothing]
    phaseSnd b aId1 SPCompleted [Nothing]

    phaseRcv a bId1 SPCompleted [Nothing]

    exchangeGreetingsMsgId 8 a bId1 b aId1
    exchangeGreetingsMsgId 6 a bId2 b aId2

    testFullSwitch a bId1 b aId1 14
    testFullSwitch a bId2 b aId2 12
  where
    withA :: (AgentClient -> IO a) -> IO a
    withA = withAgent 1 agentCfgV7 servers testDB
    withB :: (AgentClient -> IO a) -> IO a
    withB = withAgent 2 agentCfgV7 servers testDB2

testCreateQueueAuth :: (HasCallStack, HasTestEnv) => (Maybe BasicAuth, VersionSMP) -> (Maybe BasicAuth, VersionSMP) -> SndQueueSecured -> AgentMsgId -> IO Int
testCreateQueueAuth clnt1 clnt2 sqSecured baseId = do
  a <- getClient 1 clnt1 testDB
  b <- getClient 2 clnt2 testDB2
  r <- runRight $ do
    tryError (createConnection a 1 True SCMInvitation Nothing SMSubscribe) >>= \case
      Left (SMP _ AUTH) -> pure 0
      Left e -> throwError e
      Right (bId, qInfo) ->
        tryError (joinConnection b 1 True qInfo "bob's connInfo" SMSubscribe) >>= \case
          Left (SMP _ AUTH) -> pure 1
          Left e -> throwError e
          Right (aId, sqSecured') -> do
            liftIO $ sqSecured' `shouldBe` sqSecured
            ("", _, CONF confId _ "bob's connInfo") <- get a
            allowConnection a bId confId "alice's connInfo"
            get a ##> ("", bId, CON)
            get b ##> ("", aId, INFO "alice's connInfo")
            get b ##> ("", aId, CON)
            exchangeGreetingsMsgId (baseId + 1) a bId b aId
            pure 2
  disposeAgentClient a
  disposeAgentClient b
  pure r
  where
    getClient clientId (clntAuth, clntVersion) db =
      let servers = initAgentServers {smp = userServers' [ProtoServerWithAuth testSMPServer clntAuth]}
          alpn_ = Just alpnSupportedSMPHandshakes
          smpCfg = defaultClientConfig alpn_ False $ V.mkVersionRange minClientSMPRelayVersion clntVersion
          sndAuthAlg = C.AuthAlg C.SX25519
       in getSMPAgentClient' clientId agentCfg {smpCfg, sndAuthAlg} servers db

testSMPServerConnectionTest :: HasTestEnv => (ASrvTransport, AStoreType) -> Maybe BasicAuth -> SMPServerWithAuth -> IO (Either ProtocolTestFailure (Maybe (Either String ServerPublicInfo)))
testSMPServerConnectionTest (t, msType) newQueueBasicAuth srv =
  withSmpServerConfigOn t cfg' testPort2 $ \_ -> do
    -- initially passed server is not running
    withAgent 1 agentCfg initAgentServers testDB $ \a ->
      testProtocolServer a NRMInteractive 1 srv
  where
    cfg' = updateCfg (cfgMS msType) $ \cfg_ -> cfg_ {newQueueBasicAuth, information = Just testServerInformation}

testServerInformation :: ServerPublicInfo
testServerInformation =
  ServerPublicInfo
    { sourceCode = "https://github.com/simplex-chat/simplexmq",
      usageConditions = Nothing,
      operator = Nothing,
      website = Nothing,
      adminContacts = Nothing,
      complaintsContacts = Nothing,
      hosting = Nothing,
      hostingType = Nothing,
      serverCountry = Nothing
    }

testConnectionVerifyCodes :: (HasCallStack, HasTestEnv) => IO ()
testConnectionVerifyCodes =
  withAgentClients2 $ \a b -> runRight_ $ do
    (aId, bId) <- makeConnection a b
    codes1 <- getConnectionVerifyCodes a bId
    codes2 <- getConnectionVerifyCodes b aId
    liftIO $ do
      codes1 `shouldBe` codes2
      codePQ codes1 `shouldNotBe` Nothing
    liftIO $ withTransaction (store $ agentEnv a) $ \db ->
      DB.execute_ db "UPDATE ratchets SET rc_verify_code_ad = NULL, rc_verify_code_pq = NULL"
    codes1' <- getConnectionVerifyCodes a bId
    liftIO $ codes1' `shouldBe` codes1
    liftIO $ withTransaction (store $ agentEnv a) $ \db ->
      DB.execute_ db "UPDATE ratchets SET ratchet_state = NULL"
    codes1'' <- getConnectionVerifyCodes a bId
    liftIO $ codes1'' `shouldBe` codes1

testDeliveryReceipts :: (HasCallStack, HasTestEnv) => IO ()
testDeliveryReceipts =
  withAgentClients2 $ \a b -> runRight_ $ do
    (aId, bId) <- makeConnection a b
    -- a sends, b receives and sends delivery receipt
    2 <- sendMessage a bId SMP.noMsgFlags "hello"
    get a ##> ("", bId, SENT 2)
    get b =##> \case ("", c, Msg "hello") -> c == aId; _ -> False
    ackMessage b aId 2 $ Just ""
    get a =##> \case ("", c, Rcvd 2) -> c == bId; _ -> False
    ackMessage a bId 3 Nothing
    -- b sends, a receives and sends delivery receipt
    4 <- sendMessage b aId SMP.noMsgFlags "hello too"
    get b ##> ("", aId, SENT 4)
    get a =##> \case ("", c, Msg "hello too") -> c == bId; _ -> False
    ackMessage a bId 4 $ Just ""
    get b =##> \case ("", c, Rcvd 4) -> c == aId; _ -> False
    ackMessage b aId 5 (Just "") `catchError` \case (A.CMD PROHIBITED _) -> pure (); e -> liftIO $ expectationFailure ("unexpected error " <> show e)
    ackMessage b aId 5 Nothing

testDuplicateReceipt :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> Bool -> Bool -> IO ()
testDuplicateReceipt ps statusLost sentAfter = do
  alice <- getSMPAgentClient' 1 agentCfg initAgentServers testDB
  bob <- getSMPAgentClient' 2 agentCfg initAgentServers testDB2
  withSmpServerStoreMsgLogOn ps testPort $ \_ -> do
    (aliceId, bobId) <- runRight $ makeConnection alice bob
    runRight_ $ do
      2 <- sendMessage alice bobId SMP.noMsgFlags "hello"
      get alice ##> ("", bobId, SENT 2)
      liftIO $ waitDeleted (sndDeliveries alice) (bobId, 2)
      get bob =##> \case ("", c, Msg "hello") -> c == aliceId; _ -> False
      ackMessage bob aliceId 2 $ Just ""
      get alice =##> \case ("", c, RCVD MsgMeta {integrity = MsgOk, redelivered = False} [MsgReceipt {agentMsgId = 2, msgRcptStatus = MROk}]) -> c == bobId; _ -> False
      when sentAfter $ do
        4 <- sendMessage alice bobId SMP.noMsgFlags "hello 2"
        get alice ##> ("", bobId, SENT 4)
        liftIO $ waitDeleted (sndDeliveries alice) (bobId, 4)
    when statusLost $
      withTransaction (store $ agentEnv alice) (`DB.execute_` "UPDATE snd_messages SET rcpt_internal_id = NULL, rcpt_status = NULL")
    disposeAgentClient alice
    threadDelay 250000
    alice1 <- getSMPAgentClient' 3 agentCfg initAgentServers testDB
    runRight_ $ do
      subscribeConnection alice1 bobId
      get alice1 =##> \case ("", c, RCVD MsgMeta {integrity = MsgOk, redelivered = True} [MsgReceipt {agentMsgId = 2, msgRcptStatus = MROk}]) -> c == bobId; _ -> False
      ackMessage alice1 bobId 3 Nothing
    disposeAgentClient alice1
  disposeAgentClient bob

testReceiptDeletesSentMessage :: (HasCallStack, HasTestEnv) => IO ()
testReceiptDeletesSentMessage =
  withAgentClients2 $ \a b -> runRight_ $ do
    (aId, bId) <- makeConnection a b
    2 <- sendMessage a bId SMP.noMsgFlags "hello"
    get a ##> ("", bId, SENT 2)
    liftIO $ waitDeleted (sndDeliveries a) (bId, 2)
    get b =##> \case ("", c, Msg "hello") -> c == aId; _ -> False
    ackMessage b aId 2 $ Just ""
    get a =##> \case ("", c, Rcvd 2) -> c == bId; _ -> False
    ackMessage a bId 3 Nothing
    liftIO $ sndMessages a >>= (`shouldNotContain` [(bId, 2)])

testReceiptForDeletedSentMessage :: (HasCallStack, HasTestEnv) => IO ()
testReceiptForDeletedSentMessage =
  withAgentClients2 $ \a b -> runRight_ $ do
    (aId, bId) <- makeConnection a b
    2 <- sendMessage a bId SMP.noMsgFlags "hello"
    get a ##> ("", bId, SENT 2)
    liftIO $ waitDeleted (sndDeliveries a) (bId, 2)
    get b =##> \case ("", c, Msg "hello") -> c == aId; _ -> False
    liftIO $ withTransaction (store $ agentEnv a) $ \db -> deleteSndMsgsExpired db 0 100
    ackMessage b aId 2 $ Just ""
    mId <- sendMessage b aId SMP.noMsgFlags "hi"
    get b ##> ("", aId, SENT mId)
    get a =##> \case ("", c, Msg' 4 PQEncOn "hi") -> c == bId; _ -> False
    liftIO $ rcvMessages a >>= (`shouldNotContain` [(bId, 3)])

testDeliveryReceiptsConcurrent :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testDeliveryReceiptsConcurrent (t, msType) =
  withSmpServerConfigOn t cfg' testPort $ \_ -> do
    withAgentClients2 $ \a b -> do
      (aId, bId) <- runRight $ makeConnection a b
      t1 <- liftIO getCurrentTime
      concurrently_ (runClient "a" a bId) (runClient "b" b aId)
      t2 <- liftIO getCurrentTime
      diffUTCTime t2 t1 `shouldSatisfy` (< 60)
      liftIO $ noMessages a "nothing else should be delivered to alice"
      liftIO $ noMessages b "nothing else should be delivered to bob"
  where
    cfg' = updateCfg (cfgMS msType) $ \cfg_ -> cfg_ {msgQueueQuota = 256}
    runClient :: String -> AgentClient -> ConnId -> IO ()
    runClient _cName client connId = do
      concurrently_ send receive
      where
        numMsgs = 100
        send = runRight_ $
          replicateM_ numMsgs $ do
            void $ sendMessage client connId SMP.noMsgFlags "hello"
        receive =
          runRight_ $
            -- for each sent message: 1 SENT, 1 RCVD, 1 OK for acknowledging RCVD
            -- for each received message: 1 MSG, 1 OK for acknowledging MSG
            receiveLoop (numMsgs * 5)
        receiveLoop :: Int -> ExceptT AgentErrorType IO ()
        receiveLoop 0 = pure ()
        receiveLoop n = do
          r <- getWithTimeout
          case r of
            (_, _, SENT _) -> do
              -- liftIO $ print $ cName <> ": SENT"
              pure ()
            (_, _, MSG MsgMeta {recipient = (msgId, _), integrity = MsgOk} _ _) -> do
              -- liftIO $ print $ cName <> ": MSG " <> show msgId
              ackMessageAsync client (B.pack . show $ n) connId msgId (Just "")
            (_, _, RCVD MsgMeta {recipient = (msgId, _), integrity = MsgOk} _) -> do
              -- liftIO $ print $ cName <> ": RCVD " <> show msgId
              ackMessageAsync client (B.pack . show $ n) connId msgId Nothing
            (_, _, OK) -> do
              -- liftIO $ print $ cName <> ": OK"
              pure ()
            r' -> error $ "unexpected event: " <> show r'
          receiveLoop (n - 1)
        getWithTimeout :: ExceptT AgentErrorType IO (AEntityTransmission 'AEConn)
        getWithTimeout = do
          3000000 `timeout` get client >>= \case
            Just r -> pure r
            _ -> error "timeout"

appVersionsCfg :: HasTestEnv => (Word16, Word16) -> (Word16, Word16) -> (Word16, Word16) -> AgentConfig
appVersionsCfg (a1, a2) (c1, c2) (e1, e2) =
  agentCfg
    { sndAuthAlg = C.AuthAlg C.SEd25519,
      smpAgentVRange = mkVersionRange a1 a2,
      smpClientVRange = mkVersionRange c1 c2,
      e2eEncryptVRange = mkVersionRange e1 e2
    }

appVersionTests :: (ASrvTransport, AStoreType) -> Word16 -> (HasTestEnv => AgentConfig) -> Spec
appVersionTests ps agreedVersion appCfg' = do
  it "connects via invitation link of the app" $
    testAppConnection ps agreedVersion appCfg' connectViaInvitation noAction
  it "connects via invitation link of the current agent" $
    testAppConnection ps agreedVersion appCfg' (\app current -> swap <$> connectViaInvitation current app) noAction
  it "connects via contact address of the app" $
    testAppConnection ps agreedVersion appCfg' (connectViaAddress (usesAddressRatchetKeys appCfg') id) noAction
  it "connects via contact address of the current agent" $
    testAppConnection ps agreedVersion appCfg' (\app current -> swap <$> connectViaAddress False id current app) noAction
  it "connects via contact address with ratchet keys of the current agent" $
    testAppConnection ps agreedVersion appCfg' (\app current -> swap <$> connectViaAddress True (addressAsReadBy appCfg') current app) noAction
  it "switches the receiving queue of the app" $
    testAppConnection ps agreedVersion appCfg' connectViaInvitation (switchQueue agreedVersion)
  it "switches the receiving queue of the current agent" $
    testAppConnection ps agreedVersion appCfg' connectViaInvitation $ \app currentId current appId ->
      switchQueue agreedVersion current appId app currentId
  it "switches queues of a connection made before both apps are upgraded" $
    testSwitchAfterUpgrade ps appCfg' agentCfg 8
  it "switches queues of a connection made before one app is upgraded" $
    testSwitchAfterUpgrade ps appCfg' appCfg' agreedVersion
  it "connects when the app is upgraded during the join" $
    testJoinCompletedAfterUpgrade ps appCfg'

testAppConnection ::
  (HasCallStack, HasTestEnv) =>
  (ASrvTransport, AStoreType) ->
  Word16 ->
  AgentConfig ->
  (AgentClient -> AgentClient -> ExceptT AgentErrorType IO (ConnId, ConnId)) ->
  (AgentClient -> ConnId -> AgentClient -> ConnId -> ExceptT AgentErrorType IO ()) ->
  IO ()
testAppConnection ps agreedVersion appCfg' connect continue =
  withSmpServer ps $ withAgentClientsCfg2 appCfg' agentCfg $ \app current -> runRight_ $ do
    (appId, currentId) <- connect app current
    checkVersion app currentId agreedVersion
    checkVersion current appId agreedVersion
    exchangeMessages app currentId current appId
    continue app currentId current appId

noAction :: AgentClient -> ConnId -> AgentClient -> ConnId -> ExceptT AgentErrorType IO ()
noAction _ _ _ _ = pure ()

testSwitchAfterUpgrade :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> AgentConfig -> AgentConfig -> Word16 -> IO ()
testSwitchAfterUpgrade ps appCfg' aCfgAfter agreedVersion =
  withSmpServer ps $ do
    (aId, bId) <- withAgentClientsCfg2 appCfg' appCfg' $ \a b -> runRight $ do
      ids@(aId, bId) <- connectViaInvitation a b
      exchangeMessages a bId b aId
      pure ids
    withAgentClientsCfg2 aCfgAfter agentCfg $ \a b -> runRight_ $ do
      subscribeConnection a bId
      subscribeConnection b aId
      exchangeMessages a bId b aId
      checkVersion a bId agreedVersion
      checkVersion b aId agreedVersion
      switchQueue agreedVersion a bId b aId
      switchQueue agreedVersion b aId a bId

testJoinCompletedAfterUpgrade :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> AgentConfig -> IO ()
testJoinCompletedAfterUpgrade ps appCfg' =
  withAgent 1 agentCfg initAgentServers testDB $ \alice -> do
    (bobId, aliceId, cReq) <- withAgent 2 appCfg' initAgentServers testDB2 $ \bob -> do
      (bobId, cReq) <- withSmpServerStoreLogOn ps testPort $ \_ -> runRight $ createConnection alice 1 True SCMInvitation Nothing SMSubscribe
      ("", "", DOWN _ _) <- nGet alice
      (aliceId, _) <- runRight $ A.prepareConnectionToJoin bob 1 True cReq PQSupportOn
      Left (BROKER _ (NETWORK _)) <- runExceptT $ A.joinConnection bob NRMInteractive 1 aliceId True cReq "bob's connInfo" PQSupportOn SMSubscribe
      pure (bobId, aliceId, cReq)
    withAgent 2 agentCfg initAgentServers testDB2 $ \bob ->
      withSmpServerStoreLogOn ps testPort $ \_ -> runRight_ $ do
        ("", "", UP _ _) <- nGet alice
        void $ A.joinConnection bob NRMInteractive 1 aliceId True cReq "bob's connInfo" PQSupportOn SMSubscribe
        confId <- getConfirmation alice bobId "bob's connInfo"
        allowConnection alice bobId confId "alice's connInfo"
        get alice ##> ("", bobId, CON)
        get bob ##> ("", aliceId, INFO "alice's connInfo")
        get bob ##> ("", aliceId, CON)
        exchangeMessages alice bobId bob aliceId

connectViaInvitation :: HasCallStack => AgentClient -> AgentClient -> ExceptT AgentErrorType IO (ConnId, ConnId)
connectViaInvitation alice bob = do
  (bobId, cReq) <- createConnection alice 1 True SCMInvitation Nothing SMSubscribe
  (aliceId, _) <- joinConnection bob 1 True cReq "bob's connInfo" SMSubscribe
  confId <- getConfirmation alice bobId "bob's connInfo"
  allowConnection alice bobId confId "alice's connInfo"
  get alice ##> ("", bobId, CON)
  get bob ##> ("", aliceId, INFO "alice's connInfo")
  get bob ##> ("", aliceId, CON)
  pure (aliceId, bobId)

connectViaAddress ::
  HasCallStack =>
  UseRatchetKeys ->
  (ConnectionRequestUri 'CMContact -> ConnectionRequestUri 'CMContact) ->
  AgentClient ->
  AgentClient ->
  ExceptT AgentErrorType IO (ConnId, ConnId)
connectViaAddress useDR readAddress alice bob = do
  (_, CCLink cReq Nothing) <- A.createConnection alice NRMInteractive 1 True True SCMContact Nothing Nothing IKPQOn useDR SMSubscribe
  (aliceId, _) <- joinConnection bob 1 True (readAddress cReq) "bob's connInfo" SMSubscribe
  invId <-
    get alice >>= \case
      ("", _, REQ invId _ "bob's connInfo") -> pure invId
      r -> error $ "unexpected event: " <> show r
  (bobId, _) <- A.prepareConnectionToAccept alice 1 True invId PQSupportOn
  void $ acceptContact alice 1 bobId True invId "alice's connInfo" PQSupportOn SMSubscribe
  confId <- getConfirmation bob aliceId "alice's connInfo"
  allowConnection bob aliceId confId "bob's connInfo"
  get alice ##> ("", bobId, INFO "bob's connInfo")
  get alice ##> ("", bobId, CON)
  get bob ##> ("", aliceId, CON)
  pure (aliceId, bobId)

usesAddressRatchetKeys :: AgentConfig -> Bool
usesAddressRatchetKeys AgentConfig {smpAgentVRange} = maxVersion smpAgentVRange >= rpcAddressSMPAgentVersion

addressAsReadBy :: AgentConfig -> ConnectionRequestUri 'CMContact -> ConnectionRequestUri 'CMContact
addressAsReadBy cfg cReq@(CRContactUri crData _)
  | usesAddressRatchetKeys cfg = cReq
  | otherwise = CRContactUri crData Nothing

getConfirmation :: HasCallStack => AgentClient -> ConnId -> ConnInfo -> ExceptT AgentErrorType IO ConfirmationId
getConfirmation c connId connInfo =
  get c >>= \case
    ("", connId', CONF confId _ connInfo') | connId' == connId && connInfo' == connInfo -> pure confId
    r -> error $ "unexpected event: " <> show r

switchQueue :: HasCallStack => Word16 -> AgentClient -> ConnId -> AgentClient -> ConnId -> ExceptT AgentErrorType IO ()
switchQueue agreedVersion a bId b aId = do
  void $ switchConnectionAsync a "" bId
  if VersionSMPA agreedVersion >= rpcAddressSMPAgentVersion
    then fastSwitchComplete a bId b aId
    else switchComplete a bId b aId
  exchangeMessages a bId b aId

exchangeMessages :: HasCallStack => AgentClient -> ConnId -> AgentClient -> ConnId -> ExceptT AgentErrorType IO ()
exchangeMessages alice bobId bob aliceId = do
  deliverMessage alice bobId bob aliceId "hello"
  deliverMessage bob aliceId alice bobId "hello too"

deliverMessage :: HasCallStack => AgentClient -> ConnId -> AgentClient -> ConnId -> MsgBody -> ExceptT AgentErrorType IO ()
deliverMessage a bId b aId msg = do
  msgId <- sendMessage a bId SMP.noMsgFlags msg
  get a ##> ("", bId, SENT msgId)
  get b >>= \case
    ("", aId', Msg' rcvMsgId _ msg') | aId' == aId && msg' == msg -> ackMessage b aId rcvMsgId Nothing
    r -> error $ "unexpected event: " <> show r

testTwoUsers :: (HasCallStack, HasTestEnv) => IO ()
testTwoUsers = withAgentClients2 $ \a b -> do
  let nc = netCfg initAgentServers
  sessionMode nc `shouldBe` TSMSession
  runRight_ $ do
    (aId1, bId1) <- makeConnectionForUsers a 1 b 1
    exchangeGreetings a bId1 b aId1
    (aId1', bId1') <- makeConnectionForUsers a 1 b 1
    exchangeGreetings a bId1' b aId1'
    a `hasClients` 1
    b `hasClients` 1
    setNetworkConfig a nc {sessionMode = TSMEntity}
    liftIO $ threadDelay 250000
    ("", "", DOWN _ _) <- nGet a
    ("", "", UP _ _) <- nGet a
    ("", "", UP _ _) <- nGet a
    a `hasClients` 2

    exchangeGreetingsMsgId 4 a bId1 b aId1
    exchangeGreetingsMsgId 4 a bId1' b aId1'
    liftIO $ threadDelay 250000
    setNetworkConfig a nc {sessionMode = TSMUser}
    liftIO $ threadDelay 250000
    reconnected a [[bId1], [bId1']] [bId1, bId1']
    a `hasClients` 1

    aUserId2 <- createUser a False [noAuthSrvCfg testSMPServer] [noAuthSrvCfg testXFTPServer]
    (aId2, bId2) <- makeConnectionForUsers a aUserId2 b 1
    exchangeGreetings a bId2 b aId2
    (aId2', bId2') <- makeConnectionForUsers a aUserId2 b 1
    exchangeGreetings a bId2' b aId2'
    a `hasClients` 2
    b `hasClients` 1
    setNetworkConfig a nc {sessionMode = TSMEntity}
    liftIO $ threadDelay 250000
    reconnected a [[bId1, bId1'], [bId2, bId2']] [bId1, bId1', bId2, bId2']
    a `hasClients` 4
    exchangeGreetingsMsgId 6 a bId1 b aId1
    exchangeGreetingsMsgId 6 a bId1' b aId1'
    exchangeGreetingsMsgId 4 a bId2 b aId2
    exchangeGreetingsMsgId 4 a bId2' b aId2'
    liftIO $ threadDelay 250000
    setNetworkConfig a nc {sessionMode = TSMUser}
    liftIO $ threadDelay 250000
    reconnected a [[bId1], [bId1'], [bId2], [bId2']] [bId1, bId1', bId2, bId2']
    a `hasClients` 2
    exchangeGreetingsMsgId 8 a bId1 b aId1
    exchangeGreetingsMsgId 8 a bId1' b aId1'
    exchangeGreetingsMsgId 6 a bId2 b aId2
    exchangeGreetingsMsgId 6 a bId2' b aId2'
  where
    hasClients :: HasCallStack => AgentClient -> Int -> ExceptT AgentErrorType IO ()
    hasClients c n = liftIO $ M.size <$> readTVarIO (smpClients c) `shouldReturn` n
    reconnected :: HasCallStack => AgentClient -> [[ConnId]] -> [ConnId] -> ExceptT AgentErrorType IO ()
    reconnected c downs ups = liftIO $ getInAnyOrder c $ map down downs <> map up ups
      where
        down :: [ConnId] -> ATransmission -> Bool
        down cs = \case ("", "", AEvt SAENone (DOWN _ cs')) -> S.fromList cs' == S.fromList cs; _ -> False
        up :: ConnId -> ATransmission -> Bool
        up cId = \case ("", "", AEvt SAENone (UP _ [cId'])) -> cId' == cId; _ -> False

#if defined(dbPostgres)
workItemReadTests :: Spec
workItemReadTests = do
  it "should read a command deleted after its ID query" $
    readWhileDeleting createCmd (lockTable "connections") "JOIN connections cs USING (conn_id)" "DELETE FROM commands" readCommand
      `shouldReturn` True
  it "should read a ntf subscription whose connection is deleted after its ID query" $
    readWhileDeleting (createNtfSub $ NSANtf NSACreate) (lockTable "servers") "JOIN servers s ON s.host = ns.smp_host" "DELETE FROM connections" (readNtfActions testNtfServer)
      `shouldReturn` True
  it "should read a ntf SMP action whose connection is deleted after its ID query" $
    readWhileDeleting (createNtfSub $ NSASMP NSASmpKey) (lockTable "ntf_servers") "JOIN ntf_servers s USING (ntf_host, ntf_port)" "DELETE FROM connections" (readSMPActions testSMPServer)
      `shouldReturn` True
  it "should retry the read when a file is deleted while its lock is awaited" $
    readWhileDeleting createSndFile' (lockRows "snd_files") "redirect_size, redirect_digest, storage_time" "DELETE FROM snd_files" readSndFile
      `shouldReturn` False
  it "should retry the read when a ntf subscription is deleted while its update waits" $
    readWhileDeleting (createNtfSub $ NSANtf NSACreate) (lockRows "ntf_subscriptions") "SET updated_by_supervisor = 0" "DELETE FROM ntf_subscriptions" (readNtfActions testNtfServer)
      `shouldReturn` False
  it "should retry the read aborted by deadlock with ntf subscription deletion" $
    readWhileDeleting (createNtfSub $ NSANtf NSACreate) (lockTable "servers") "JOIN servers s ON s.host = ns.smp_host" "DELETE FROM ntf_subscriptions" (readNtfActions testNtfServer)
      `shouldReturn` False
  it "should mark a command failed when its read fails" $
    withAgent 1 agentCfg initAgentServers testDB $ \a -> do
      let st = store $ agentEnv a
      withTransaction st $ \db -> createCmd db >> DB.execute_ db "UPDATE commands SET command = 'bad'::bytea"
      doWork <- newTMVarIO ()
      runReaderT (runExceptT $ readCommand a doWork $ \_ -> pure ()) (agentEnv a) `shouldReturn` Right ()
      events <- atomically $ flushTBQueue $ subQ a
      length (filter workerError events) `shouldBe` 1
      withTransaction st (`DB.query_` "SELECT failed FROM commands") `shouldReturn` [Only (1 :: Int)]
  it "should retry the read 3 times on the same connection after serialization failures" $ do
    (r, pids) <- readWithErrors 3 "40001"
    r `shouldBe` Right ()
    attemptsOn pids `shouldBe` (4, 1)
  it "should retry the read after deadlocks" $ do
    (r, pids) <- readWithErrors 2 "40P01"
    r `shouldBe` Right ()
    attemptsOn pids `shouldBe` (3, 1)
  it "should report INTERNAL when serialization failures continue after 3 retries" $ do
    (Left (A.INTERNAL e), pids) <- readWithErrors 4 "40001"
    e `shouldContain` "sqlState = \\\"40001\\\""
    attemptsOn pids `shouldBe` (4, 1)
  it "should not retry the read after other database errors" $ do
    (Left (A.INTERNAL e), pids) <- readWithErrors 1 "23505"
    e `shouldContain` "sqlState = \\\"23505\\\""
    attemptsOn pids `shouldBe` (1, 1)
  where
    attemptsOn :: [Int] -> (Int, Int)
    attemptsOn pids = (length pids, S.size $ S.fromList pids)
    createCmd :: DB.Connection -> IO ()
    createCmd db = do
      createConn db
      createCommand db "1" "conn1" Nothing (AClientCommand $ NEW True (ACM SCMInvitation) IKPQOn SMSubscribe False) `shouldReturn` Right ()
    readCommand a doWork = withWork a doWork $ \db -> getPendingServerCommand db "conn1" Nothing
    createNtfSub :: HasTestEnv => NtfSubAction -> DB.Connection -> IO ()
    createNtfSub action db = do
      let ProtocolServer {host = ntfHost, port = ntfPort, keyHash = ntfKeyHash} = testNtfServer
      createConn db
      void $ createServer db testSMPServer
      DB.execute db "INSERT INTO ntf_servers (ntf_host, ntf_port, ntf_key_hash) VALUES (?,?,?)" (ntfHost, ntfPort, ntfKeyHash)
      createNtfSubscription db (newNtfSubscription 1 "conn1" testSMPServer Nothing testNtfServer NASNew) action `shouldReturn` Right ()
    readNtfActions srv a doWork = withWorkItems a doWork $ withStoreIsolation' a RepeatableRead $ \db -> getNextNtfSubNTFActions db srv 10
    readSMPActions srv a doWork = withWorkItems a doWork $ withStoreIsolation' a RepeatableRead $ \db -> getNextNtfSubSMPActions db srv 10
    createSndFile' :: DB.Connection -> IO ()
    createSndFile' db = do
      g <- C.newRandom
      key <- atomically $ C.randomSbKey g
      nonce <- atomically $ C.randomCbNonce g
      Right sfId <- createSndFile db g 1 (CryptoFile "testfile" Nothing) 1 "test.xftp" key nonce Nothing Nothing
      startPreparedSndFile db sfId `shouldReturn` Right ()
    readSndFile a doWork = withWork a doWork (`getNextSndFileToPrepare` 86400)
    createConn :: DB.Connection -> IO ()
    createConn db = DB.execute db "INSERT INTO connections (user_id, conn_id, conn_mode) VALUES (?,?,?)" (1 :: Int64, "conn1" :: ConnId, SCMInvitation)
    lockTable :: Query -> DB.Connection -> IO ()
    lockTable table db = DB.execute_ db $ "LOCK TABLE " <> table <> " IN ACCESS EXCLUSIVE MODE"
    lockRows :: Query -> DB.Connection -> IO ()
    lockRows table db = void (DB.query_ db ("SELECT 1 FROM " <> table <> " FOR UPDATE") :: IO [Only Int])

readWhileDeleting :: HasTestEnv => (DB.Connection -> IO ()) -> (DB.Connection -> IO ()) -> String -> Query -> (AgentClient -> TMVar () -> (a -> AM ()) -> AM ()) -> IO Bool
readWhileDeleting createItem lockItem waitingQuery deleteItem readItem = withAgent 1 agentCfg initAgentServers testDB $ \a -> do
  let st = store $ agentEnv a
  withTransaction st createItem
  doWork <- newTMVarIO ()
  itemRead <- newTVarIO False
  reading <- withTransaction st $ \db -> do
    lockItem db
    [Only holder] <- DB.query_ db "SELECT pg_backend_pid()"
    r <- async $ runReaderT (runExceptT $ readItem a doWork $ \_ -> atomically $ writeTVar itemRead True) (agentEnv a)
    waitForLock st holder waitingQuery
    DB.execute_ db deleteItem
    pure r
  wait reading `shouldReturn` Right ()
  events <- atomically $ flushTBQueue $ subQ a
  filter workerError events `shouldBe` []
  readTVarIO itemRead

workerError :: ATransmission -> Bool
workerError (_, _, AEvt _ e) = case e of
  ERR _ -> True
  ERRS _ -> True
  _ -> False

readWithErrors :: HasTestEnv => Int -> Query -> IO (Either AgentErrorType (), [Int])
readWithErrors failures errCode = withAgent 1 agentCfg initAgentServers testDB $ \a -> do
  pids <- newIORef []
  r <- runReaderT (runExceptT $ withStoreIsolation' a RepeatableRead $ readItem pids) (agentEnv a)
  (r,) <$> readIORef pids
  where
    readItem pids db = do
      [Only pid] <- DB.query_ db "SELECT pg_backend_pid()"
      n <- atomicModifyIORef' pids $ \ps -> (pid : ps, length ps)
      when (n < failures) $ DB.execute_ db $ "DO $$ BEGIN RAISE EXCEPTION 'test' USING ERRCODE = '" <> errCode <> "'; END $$"

waitForLock :: DBStore -> Int -> String -> IO ()
waitForLock st holder waitingQuery = timeout 5000000 waitLoop `shouldReturn` Just ()
  where
    waitLoop = do
      [Only waiting] <-
        withTransaction st $ \db ->
          DB.query db "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE ? = ANY (pg_blocking_pids(pid)) AND position(? IN query) > 0)" (holder, waitingQuery)
      unless waiting $ threadDelay 10000 >> waitLoop

connectionDeletionTests :: Spec
connectionDeletionTests =
  it "should delete a connection while the delivery of its sent message is deleted" $
    withAgent 1 agentCfg initAgentServers testDB $ \a -> do
      let st = store $ agentEnv a
          connId = "conn1"
      g <- C.newRandom
      sndPrivateKey <- atomically $ C.generatePrivateAuthKey C.SEd25519 g
      (dhPubKey, dhPrivKey) <- atomically $ C.generateKeyPair g
      let sq =
            SndQueue
              { userId = 1,
                connId,
                server = testSMPServer,
                sndId = SMP.EntityId "1",
                queueMode = Nothing,
                sndPrivateKey,
                e2ePubKey = Nothing,
                e2eDhSecret = C.dh' dhPubKey dhPrivKey,
                status = Active,
                dbQueueId = DBEntityId 1,
                primary = True,
                dbReplaceQueueId = Nothing,
                sndSwchStatus = Nothing,
                smpClientVersion = Version 1
              }
      withTransaction st $ \db -> do
        DB.execute db "INSERT INTO connections (user_id, conn_id, conn_mode) VALUES (1,?,?)" (connId, SCMInvitation)
        DB.execute db "INSERT INTO messages (conn_id, internal_id, internal_ts, internal_snd_id, msg_type) VALUES (?,1,now(),1,'')" (Only connId)
        DB.execute db "INSERT INTO snd_messages (conn_id, internal_snd_id, internal_id, internal_hash) VALUES (?,1,1,'')" (Only connId)
        DB.execute db "INSERT INTO snd_message_deliveries (conn_id, snd_queue_id, internal_id) VALUES (?,1,1)" (Only connId)
      (delivery, deletion) <- withTransaction st $ \db -> do
        _ :: [Only Int] <- DB.query_ db "SELECT 1 FROM snd_messages FOR UPDATE"
        [Only holder] <- DB.query_ db "SELECT pg_backend_pid()"
        deliveryPid <- newEmptyMVar
        delivery <- async $ withTransaction st $ \db' -> do
          [Only pid] <- DB.query_ db' "SELECT pg_backend_pid()"
          putMVar deliveryPid pid
          deleteSndMsgDelivery db' connId sq (InternalId 1) False
        waitForLock st holder "FROM snd_messages"
        deletion <- async $ withTransaction st $ \db' -> deleteConn db' Nothing connId
        readMVar deliveryPid >>= \pid -> waitForLock st pid "DELETE FROM connections"
        pure (delivery, deletion)
      wait delivery `shouldReturn` ()
      wait deletion `shouldReturn` Just connId
#endif

testClientServiceConnection :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testClientServiceConnection ps = do
  ((sId, uId), qIdHash) <- withSmpServerStoreLogOn ps testPort $ \_ -> do
    conns@(sId, uId) <- withAgentClientsServers2 (agentCfg, initAgentServersClientService) (agentCfg, initAgentServers) $ \service user -> runRight $ do
      conns@(sId, uId) <- makeConnection service user
      exchangeGreetings service uId user sId
      pure conns
    withAgentClientsServers2 (agentCfg, initAgentServersClientService) (agentCfg, initAgentServers) $ \service user -> runRight $ do
      liftIO $ threadDelay 250000
      [(_, Right (SMP.ServiceSubResult Nothing (SMP.ServiceSub _ 1 qIdHash)))] <- M.toList <$> subscribeClientServices service 1
      ("", "", SERVICE_ALL _) <- nGet service
      subscribeConnection user sId
      exchangeGreetingsMsgId 4 service uId user sId
      pure (conns, qIdHash)
  (uId', sId') <- withAgentClientsServers2 (agentCfg, initAgentServersClientService) (agentCfg, initAgentServers) $ \service user -> do
    withSmpServerStoreLogOn ps testPort $ \_ -> runRight $ do
      liftIO $ threadDelay 250000
      subscribeAllConnections service False Nothing
      liftIO $ getInAnyOrder service
        [ \case ("", "", AEvt SAENone (SERVICE_UP _ (SMP.ServiceSubResult Nothing (SMP.ServiceSub _ 1 qIdHash')))) -> qIdHash' == qIdHash; _ -> False,
          \case ("", "", AEvt SAENone (SERVICE_ALL _)) -> True; _ -> False
        ]
      subscribeConnection user sId
      exchangeGreetingsMsgId 6 service uId user sId
    ("", "", DOWN _ [_]) <- nGet user
    ("", "", SERVICE_DOWN _ (SMP.ServiceSub _ 1 qIdHash')) <- nGet service
    qIdHash' `shouldBe` qIdHash
    withSmpServerStoreLogOn ps testPort $ \_ -> runRight $ do
      ("", "", UP _ [_]) <- nGet user
      -- Nothing in ServiceSubResult confirms that both counts and IDs hash match
      -- SERVICE_ALL may be deliverd before SERVICE_UP event in case there are no messages to deliver
      liftIO $ getInAnyOrder service
        [ \case ("", "", AEvt SAENone (SERVICE_UP _ (SMP.ServiceSubResult Nothing (SMP.ServiceSub _ 1 qIdHash'')))) -> qIdHash'' == qIdHash; _ -> False,
          \case ("", "", AEvt SAENone (SERVICE_ALL _)) -> True; _ -> False
        ]
      exchangeGreetingsMsgId 8 service uId user sId
      conns'@(uId', sId') <- makeConnection user service -- opposite direction
      exchangeGreetings user sId' service uId'
      pure conns'
  withAgentClientsServers2 (agentCfg, initAgentServersClientService) (agentCfg, initAgentServers) $ \service user -> do
    withSmpServerStoreLogOn ps testPort $ \_ -> runRight $ do
      liftIO $ threadDelay 250000
      subscribeAllConnections service False Nothing
      liftIO $ getInAnyOrder service
        [ \case ("", "", AEvt SAENone (SERVICE_UP _ (SMP.ServiceSubResult Nothing (SMP.ServiceSub _ 2 _)))) -> True; _ -> False,
          \case ("", "", AEvt SAENone (SERVICE_ALL _)) -> True; _ -> False
        ]
      -- TODO [certs rcv] test message delivery during subscription
      subscribeAllConnections user False Nothing
      ("", "", UP _ [_, _]) <- nGet user
      exchangeGreetingsMsgId 4 user sId' service uId'
      exchangeGreetingsMsgId 10 service uId user sId

testClientServiceIDChange :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testClientServiceIDChange ps@(_, ASType qs _) = do
  (sId, uId) <- withAgentClientsServers2 (agentCfg, initAgentServersClientService) (agentCfg, initAgentServers) $ \service user -> do
    conns <- withSmpServerStoreLogOn ps testPort $ \_ -> runRight $ do
      conns@(sId, uId) <- makeConnection service user
      exchangeGreetings service uId user sId
      pure conns
    ("", "", SERVICE_DOWN _ (SMP.ServiceSub _ 1 _)) <- nGet service
    ("", "", DOWN _ [_]) <- nGet user
    withSmpServerStoreLogOn ps testPort $ \_ -> do
      getInAnyOrder service
        [ \case ("", "", AEvt SAENone (SERVICE_UP _ (SMP.ServiceSubResult Nothing (SMP.ServiceSub _ 1 _)))) -> True; _ -> False,
          \case ("", "", AEvt SAENone (SERVICE_ALL _)) -> True; _ -> False
        ]
      ("", "", UP _ [_]) <- nGet user
      pure ()
    ("", "", SERVICE_DOWN _ (SMP.ServiceSub _ 1 _)) <- nGet service
    ("", "", DOWN _ [_]) <- nGet user
    pure conns
  _ :: () <- case qs of
    SQSPostgres -> do
#if defined(dbServerPostgres)
      st <- either (error . show) pure =<< Postgres.createDBStore testStoreDBOpts serverMigrations (MigrationConfig MCError Nothing)
      void $ Postgres.withTransaction st (`PSQL.execute_` "DELETE FROM services")
#else
      pure ()
#endif
    SQSMemory -> do
      s <- readFile testStoreLogFile
      removeFile testStoreLogFile
      writeFile testStoreLogFile $ unlines $ filter (not . ("NEW_SERVICE" `isPrefixOf`)) $ lines s
  withAgentClientsServers2 (agentCfg, initAgentServersClientService) (agentCfg, initAgentServers) $ \service user -> do
    withSmpServerStoreLogOn ps testPort $ \_ -> runRight $ do
      liftIO $ threadDelay 250000
      subscribeAllConnections service False Nothing
      liftIO $ getInAnyOrder service
        [ \case ("", "", AEvt SAENone (SERVICE_UP _ (SMP.ServiceSubResult (Just (SMP.SSErrorQueueCount 1 0)) (SMP.ServiceSub _ 0 _)))) -> True; _ -> False,
          \case ("", "", AEvt SAENone (SERVICE_ALL _)) -> True; _ -> False,
          \case ("", "", AEvt SAENone (UP _ [_])) -> True; _ -> False
        ]
      subscribeAllConnections user False Nothing
      ("", "", UP _ [_]) <- nGet user
      exchangeGreetingsMsgId 4 service uId user sId
    ("", "", SERVICE_DOWN _ (SMP.ServiceSub _ 1 _)) <- nGet service
    ("", "", DOWN _ [_]) <- nGet user
    pure ()
  -- disable service in the client
  withAgentClientsServers2 (agentCfg, initAgentServers) (agentCfg, initAgentServers) $ \notService user -> do
    withSmpServerStoreLogOn ps testPort $ \_ -> runRight $ do
      subscribeAllConnections notService False Nothing
      ("", "", UP _ [_]) <- nGet notService
      subscribeAllConnections user False Nothing
      ("", "", UP _ [_]) <- nGet user
      exchangeGreetingsMsgId 6 notService uId user sId

-- | Test that service subscription is correctly cleared and re-established
-- when server temporarily stops supporting services (askClientCert = False).
testServiceUnavailableClearsPending :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testServiceUnavailableClearsPending (t, msType) = do
  -- Same agent across all phases to test pendingServiceSub persistence
  withAgentClientsServers2 (agentCfg, initAgentServersClientService) (agentCfg, initAgentServers) $ \service user -> do
    -- Phase 1: Establish connection with active service subscription on normal server
    (_sId, _uId) <- withSmpServerStoreLogOn (t, msType) testPort $ \_ -> runRight $ do
      conns@(sId, uId) <- makeConnection service user
      exchangeGreetings service uId user sId
      pure conns
    ("", "", SERVICE_DOWN _ _) <- nGet service
    ("", "", DOWN _ [_]) <- nGet user
    -- Phase 2: Server without service support: agent gets NO_SERVICE, queue resubscribed without service
    let cfgNoService = updateCfg (cfgMS msType) $ \(cfg' :: ServerConfig s) ->
          let ServerConfig {transportConfig} = cfg'
           in cfg' {transportConfig = transportConfig {askClientCert = False}} :: ServerConfig s
    withSmpServerConfigOn t cfgNoService testPort $ \_ -> do
      ("", "", ERR (BROKER _ NO_SERVICE)) <- get service
      ("", "", UP _ [_]) <- nGet service
      ("", "", UP _ [_]) <- nGet user
      pure ()
    ("", "", DOWN _ [_]) <- nGet service
    ("", "", DOWN _ [_]) <- nGet user
    -- Phase 3: Server with service support restored: only queue subscription, no service subscription
    withSmpServerStoreLogOn (t, msType) testPort $ \_ -> do
      e1 <- nGet service
      case e1 of
        ("", "", UP _ [_]) -> pure () -- Fixed: only queue subscription, no service subscription
        ("", "", SERVICE_UP _ _) ->
          expectationFailure "pendingServiceSub not cleared, service subscription attempted again"
        ("", "", SERVICE_ALL _) ->
          expectationFailure "pendingServiceSub not cleared, service subscription attempted again"
        other -> expectationFailure $ "Unexpected first event: " <> show other
      ("", "", UP _ [_]) <- nGet user
      pure ()
    -- Phase 4: After another reconnect cycle, service subscription is re-established
    ("", "", SERVICE_DOWN _ _) <- nGet service
    ("", "", DOWN _ [_]) <- nGet user
    withSmpServerStoreLogOn (t, msType) testPort $ \_ -> do
      liftIO $ getInAnyOrder service
        [ \case ("", "", AEvt SAENone (SERVICE_UP _ _)) -> True; _ -> False,
          \case ("", "", AEvt SAENone (SERVICE_ALL _)) -> True; _ -> False
        ]
      ("", "", UP _ [_]) <- nGet user
      pure ()

-- | Test that service subscription recovers when service ID changes on reconnect.
-- Server restart with deleted service causes new service ID, triggering SSErrorServiceId.
-- Queues should be unassociated, resubscribed, and re-associated with new service.
testServiceIdChangeOnReconnect :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testServiceIdChangeOnReconnect ps@(_, ASType qs _) = do
  withAgentClientsServers2 (agentCfg, initAgentServersClientService) (agentCfg, initAgentServers) $ \service user -> do
    -- Phase 1: Establish connection with active service subscription
    (_sId, _uId) <- withSmpServerStoreLogOn ps testPort $ \_ -> runRight $ do
      conns@(sId, uId) <- makeConnection service user
      exchangeGreetings service uId user sId
      pure conns
    ("", "", SERVICE_DOWN _ _) <- nGet service
    ("", "", DOWN _ [_]) <- nGet user
    -- Delete service from server storage, keeping queues
    _ :: () <- case qs of
      SQSPostgres -> do
#if defined(dbServerPostgres)
        st <- either (error . show) pure =<< Postgres.createDBStore testStoreDBOpts serverMigrations (MigrationConfig MCError Nothing)
        void $ Postgres.withTransaction st (`PSQL.execute_` "DELETE FROM services")
#else
        pure ()
#endif
      SQSMemory -> do
        s <- readFile testStoreLogFile
        removeFile testStoreLogFile
        writeFile testStoreLogFile $ unlines $ filter (not . ("NEW_SERVICE" `isPrefixOf`)) $ lines s
    -- Phase 2: Server restart with deleted service - new service ID, SSErrorServiceId
    withSmpServerStoreLogOn ps testPort $ \_ -> do
      ("", "", SERVICE_UP _ _) <- nGet service
      ("", "", UP _ [_]) <- nGet user
      pure ()
    -- Phase 3: Normal reconnect - service should subscribe normally
    ("", "", SERVICE_DOWN _ _) <- nGet service
    ("", "", DOWN _ [_]) <- nGet user
    withSmpServerStoreLogOn ps testPort $ \_ -> do
      liftIO $ getInAnyOrder service
        [ \case ("", "", AEvt SAENone (SERVICE_UP _ _)) -> True; _ -> False,
          \case ("", "", AEvt SAENone (SERVICE_ALL _)) -> True; _ -> False
        ]
      ("", "", UP _ [_]) <- nGet user
      pure ()

-- | Test that subscribeAllConnections handles service unavailable on startup.
-- Agent has service credentials but server doesn't support services (askClientCert = False).
testServiceUnavailableOnStartup :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testServiceUnavailableOnStartup (t, msType) = do
  let srv = initAgentServersClientService
      noSrv = initAgentServers
  -- Phase 1: Establish connection with service
  (sId, uId) <- withAgentClientsServers2 (agentCfg, srv) (agentCfg, noSrv) $ \service user ->
    withSmpServerStoreLogOn (t, msType) testPort $ \_ -> runRight $ do
      conns@(sId, uId) <- makeConnection service user
      exchangeGreetings service uId user sId
      pure conns
  -- Phase 2: Server without service support, new service agent
  let cfgNoService = updateCfg (cfgMS msType) $ \(cfg' :: ServerConfig s) ->
        let ServerConfig {transportConfig} = cfg'
         in cfg' {transportConfig = transportConfig {askClientCert = False}} :: ServerConfig s
  -- Phase 2: Server without service support, service agent gets NO_SERVICE
  withAgentClientsServers2 (agentCfg, srv) (agentCfg, noSrv) $ \service user ->
    withSmpServerConfigOn t cfgNoService testPort $ \_ -> runRight $ do
      subscribeAllConnections service False Nothing
      ("", "", ERR (BROKER _ NO_SERVICE)) <- get service
      ("", "", UP _ [_]) <- nGet service
      subscribeAllConnections user False Nothing
      ("", "", UP _ [_]) <- nGet user
      exchangeGreetingsMsgId 4 service uId user sId
  -- Phase 3: Normal server - cert was deleted, new cert generated,
  -- no service sub in DB yet, queues subscribed individually
  withAgentClientsServers2 (agentCfg, srv) (agentCfg, noSrv) $ \service user ->
    withSmpServerStoreLogOn (t, msType) testPort $ \_ -> runRight $ do
      liftIO $ threadDelay 250000
      subscribeAllConnections service False Nothing
      ("", "", UP _ [_]) <- nGet service
      subscribeAllConnections user False Nothing
      ("", "", UP _ [_]) <- nGet user
      exchangeGreetingsMsgId 6 service uId user sId

testMigrateConnectionsToService :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testMigrateConnectionsToService ps = do
  (((sId1, uId1), (uId2, sId2)), ((sId3, uId3), (uId4, sId4)), ((sId5, uId5), (uId6, sId6))) <-
    withSmpServerStoreLogOn ps testPort $ \_ -> do
      -- starting without service
      cs12@((sId1, uId1), (uId2, sId2)) <-
        withAgentClientsServers2 (agentCfg, initAgentServers) (agentCfg, initAgentServers) $ \notService user ->
          runRight $ (,) <$> makeConnection notService user <*> makeConnection user notService
      -- migrating to service
      cs34@((sId3, uId3), (uId4, sId4)) <-
        withAgentClientsServers2 (agentCfg, initAgentServersClientService) (agentCfg, initAgentServers) $ \service user -> runRight $ do
          subscribeAllConnections service False Nothing
          service `up` 2
          subscribeAllConnections user False Nothing
          user `up` 2
          exchangeGreetingsMsgId 2 service uId1 user sId1
          exchangeGreetingsMsgId 2 service uId2 user sId2
          (,) <$> makeConnection service user <*> makeConnection user service
      -- starting as service
      cs56 <-
        withAgentClientsServers2 (agentCfg, initAgentServersClientService) (agentCfg, initAgentServers) $ \service user -> runRight $ do
          subscribeAllConnections service False Nothing
          liftIO $ getInAnyOrder service
            [ \case ("", "", AEvt SAENone (SERVICE_UP _ (SMP.ServiceSubResult Nothing (SMP.ServiceSub _ 4 _)))) -> True; _ -> False,
              \case ("", "", AEvt SAENone (SERVICE_ALL _)) -> True; _ -> False
            ]
          subscribeAllConnections user False Nothing
          user `up` 4
          exchangeGreetingsMsgId 4 service uId1 user sId1
          exchangeGreetingsMsgId 4 service uId2 user sId2
          exchangeGreetingsMsgId 2 service uId3 user sId3
          exchangeGreetingsMsgId 2 service uId4 user sId4
          (,) <$> makeConnection service user <*> makeConnection user service
      pure (cs12, cs34, cs56)
  -- server reconnecting resubscribes service
  let testSendMessages6 s u n = do
        exchangeGreetingsMsgId (n + 4) s uId1 u sId1
        exchangeGreetingsMsgId (n + 4) s uId2 u sId2
        exchangeGreetingsMsgId (n + 2) s uId3 u sId3
        exchangeGreetingsMsgId (n + 2) s uId4 u sId4
        exchangeGreetingsMsgId n s uId5 u sId5
        exchangeGreetingsMsgId n s uId6 u sId6
  withAgentClientsServers2 (agentCfg, initAgentServersClientService) (agentCfg, initAgentServers) $ \service user -> do
    withSmpServerStoreLogOn ps testPort $ \_ -> runRight_ $ do
      subscribeAllConnections service False Nothing
      liftIO $ getInAnyOrder service
        [ \case ("", "", AEvt SAENone (SERVICE_UP _ (SMP.ServiceSubResult Nothing (SMP.ServiceSub _ 6 _)))) -> True; _ -> False,
          \case ("", "", AEvt SAENone (SERVICE_ALL _)) -> True; _ -> False
        ]
      subscribeAllConnections user False Nothing
      user `up` 6
      testSendMessages6 service user 2
    ("", "", SERVICE_DOWN _ (SMP.ServiceSub _ 6 _)) <- nGet service
    user `down` 6
    withSmpServerStoreLogOn ps testPort $ \_ -> runRight_ $ do
      liftIO $ getInAnyOrder service
        [ \case ("", "", AEvt SAENone (SERVICE_UP _ (SMP.ServiceSubResult Nothing (SMP.ServiceSub _ 6 _)))) -> True; _ -> False,
          \case ("", "", AEvt SAENone (SERVICE_ALL _)) -> True; _ -> False
        ]
      user `up` 6
      testSendMessages6 service user 4
    ("", "", SERVICE_DOWN _ (SMP.ServiceSub _ 6 _)) <- nGet service
    user `down` 6
  -- disabling service and adding connections
  ((sId7, uId7), (uId8, sId8)) <-
    withAgentClientsServers2 (agentCfg, initAgentServers) (agentCfg, initAgentServers) $ \notService user -> do
      cs78@((sId7, uId7), (uId8, sId8)) <-
        withSmpServerStoreLogOn ps testPort $ \_ -> runRight $ do
          subscribeAllConnections notService False Nothing
          notService `up` 6
          subscribeAllConnections user False Nothing
          user `up` 6
          testSendMessages6 notService user 6
          (,) <$> makeConnection notService user <*> makeConnection user notService
      notService `down` 8
      user `down` 8
      withSmpServerStoreLogOn ps testPort $ \_ -> runRight $ do
        notService `up` 8
        user `up` 8
        testSendMessages6 notService user 8
        exchangeGreetingsMsgId 2 notService uId7 user sId7
        exchangeGreetingsMsgId 2 notService uId8 user sId8
      notService `down` 8
      user `down` 8
      pure cs78
  let testSendMessages8 s u n = do
        testSendMessages6 s u (n + 8)
        exchangeGreetingsMsgId (n + 2) s uId7 u sId7
        exchangeGreetingsMsgId (n + 2) s uId8 u sId8
  -- re-enabling service and adding connections
  withAgentClientsServers2 (agentCfg, initAgentServersClientService) (agentCfg, initAgentServers) $ \service user -> do
    withSmpServerStoreLogOn ps testPort $ \_ -> runRight_ $ do
      subscribeAllConnections service False Nothing
      service `up` 8
      subscribeAllConnections user False Nothing
      user `up` 8
      testSendMessages8 service user 2
    ("", "", SERVICE_DOWN _ (SMP.ServiceSub _ 8 _)) <- nGet service
    user `down` 8
    -- re-connect to server
    withSmpServerStoreLogOn ps testPort $ \_ -> runRight_ $ do
      liftIO $ getInAnyOrder service
        [ \case ("", "", AEvt SAENone (SERVICE_UP _ (SMP.ServiceSubResult Nothing (SMP.ServiceSub _ 8 _)))) -> True; _ -> False,
          \case ("", "", AEvt SAENone (SERVICE_ALL _)) -> True; _ -> False
        ]
      user `up` 8
      testSendMessages8 service user 4
    ("", "", SERVICE_DOWN _ (SMP.ServiceSub _ _ _)) <- nGet service -- should be 8 here
    user `down` 8
  -- restart agents
  withAgentClientsServers2 (agentCfg, initAgentServersClientService) (agentCfg, initAgentServers) $ \service user -> do
    withSmpServerStoreLogOn ps testPort $ \_ -> runRight_ $ do
      subscribeAllConnections service False Nothing
      liftIO $ getInAnyOrder service
        [ \case ("", "", AEvt SAENone (SERVICE_UP _ (SMP.ServiceSubResult Nothing (SMP.ServiceSub _ 8 _)))) -> True; _ -> False,
          \case ("", "", AEvt SAENone (SERVICE_ALL _)) -> True; _ -> False
        ]
      subscribeAllConnections user False Nothing
      user `up` 8
      testSendMessages8 service user 6
    ("", "", SERVICE_DOWN _ (SMP.ServiceSub _ 8 _)) <- nGet service
    user `down` 8
    runRight_ $ do
      void $ sendMessage user sId7 SMP.noMsgFlags "hello 1"
      void $ sendMessage user sId8 SMP.noMsgFlags "hello 2"
    -- re-connect to server
    withSmpServerStoreLogOn ps testPort $ \_ -> runRight_ $ do
      liftIO $ getInAnyOrder service
        [ \case ("", "", AEvt SAENone (SERVICE_UP _ (SMP.ServiceSubResult Nothing (SMP.ServiceSub _ 8 _)))) -> True; _ -> False,
          \case ("", c, AEvt SAEConn (Msg "hello 1")) -> c == uId7; _ -> False,
          \case ("", c, AEvt SAEConn (Msg "hello 2")) -> c == uId8; _ -> False,
          \case ("", "", AEvt SAENone (SERVICE_ALL _)) -> True; _ -> False
        ]
      liftIO $ getInAnyOrder user
        [ \case ("", "", AEvt SAENone (UP _ [_, _, _, _, _, _, _, _])) -> True; _ -> False,
          \case ("", c, AEvt SAEConn (SENT 10)) -> c == sId7; _ -> False,
          \case ("", c, AEvt SAEConn (SENT 10)) -> c == sId8; _ -> False
        ]
      testSendMessages6 service user 16
  where
    up c n = do
      ("", "", UP _ conns) <- nGet c
      liftIO $ length conns `shouldBe` n
    down c n = do
      ("", "", DOWN _ conns) <- nGet c
      liftIO $ length conns `shouldBe` n

getSMPAgentClient' :: Int -> AgentConfig -> InitialAgentServers -> String -> IO AgentClient
getSMPAgentClient' clientId cfg' initServers dbPath = do
  Right st <- liftIO $ createStore dbPath
  Right c <- runExceptT $ getSMPAgentClient_ clientId cfg' initServers st False
  when (dbNew st) $ insertUser st
  pure c

#if defined(dbPostgres)
createStore :: String -> IO (Either MigrationError DBStore)
createStore schema = createAgentStore dbOpts $ MigrationConfig MCError Nothing
  where
    dbOpts =
      DBOpts
        { connstr = testDBConnstr,
          schema = B.pack schema,
          poolSize = 10,
          createSchema = True
        }

insertUser :: DBStore -> IO ()
insertUser st = withTransaction st (`DB.execute_` "INSERT INTO users DEFAULT VALUES")

lockClientNotices :: DB.Connection -> IO ()
lockClientNotices db = DB.execute_ db "LOCK TABLE client_notices"
#else
createStore :: String -> IO (Either MigrationError DBStore)
createStore dbPath = createAgentStore (DBOpts dbPath [] "" False True DB.TQOff) (MigrationConfig MCError Nothing)

insertUser :: DBStore -> IO ()
insertUser st = withTransaction st (`DB.execute_` "INSERT INTO users (user_id) VALUES (1)")

lockClientNotices :: DB.Connection -> IO ()
lockClientNotices _ = pure ()
#endif

testServerMultipleIdentities :: (HasCallStack, HasTestEnv) => IO ()
testServerMultipleIdentities =
  withAgentClients2 $ \alice bob -> runRight_ $ do
    (bobId, cReq) <- createConnection alice 1 True SCMInvitation Nothing SMSubscribe
    (aliceId, sqSecured) <- joinConnection bob 1 True cReq "bob's connInfo" SMSubscribe
    liftIO $ sqSecured `shouldBe` True
    ("", _, CONF confId _ "bob's connInfo") <- get alice
    allowConnection alice bobId confId "alice's connInfo"
    get alice ##> ("", bobId, CON)
    get bob ##> ("", aliceId, INFO "alice's connInfo")
    get bob ##> ("", aliceId, CON)
    exchangeGreetings alice bobId bob aliceId
    -- this saves queue with second server identity
    bob' <- liftIO $ do
      Left (BROKER _ (NETWORK _)) <- runExceptT $ joinConnection bob 1 True secondIdentityCReq "bob's connInfo" SMSubscribe
      disposeAgentClient bob
      threadDelay 250000
      getSMPAgentClient' 3 agentCfg initAgentServers testDB2
    subscribeConnection bob' aliceId
    exchangeGreetingsMsgId 4 alice bobId bob' aliceId
    liftIO $ disposeAgentClient bob'
  where
    secondIdentityCReq :: ConnectionRequestUri 'CMInvitation
    secondIdentityCReq =
      CRInvitationUri
        connReqData
          { crSmpQueues =
              [ SMPQueueUri
                  supportedSMPClientVRange
                  queueAddr
                    { smpServer = SMPServer "localhost" testPort (C.KeyHash "\215m\248\251")
                    }
              ]
          }
        testE2ERatchetParams12

testWaitForUserNetwork :: HasTestEnv => IO ()
testWaitForUserNetwork = withAgent 1 aCfg initAgentServers testDB $ \a -> do
  noNetworkDelay a
  setUserNetworkInfo a $ UserNetworkInfo UNNone False
  networkDelay a 100000
  networkDelay a 100000
  setUserNetworkInfo a $ UserNetworkInfo UNCellular True
  noNetworkDelay a
  setUserNetworkInfo a $ UserNetworkInfo UNCellular False
  networkDelay a 100000
  concurrently_
    (threadDelay 50000 >> setUserNetworkInfo a (UserNetworkInfo UNCellular True))
    (networkDelay a 50000)
  noNetworkDelay a
  where
    aCfg = agentCfg {userNetworkInterval = 100000, userOfflineDelay = 0}

testDoNotResetOnlineToOffline :: HasTestEnv => IO ()
testDoNotResetOnlineToOffline = withAgent 1 aCfg initAgentServers testDB $ \a -> do
  noNetworkDelay a
  setUserNetworkInfo a $ UserNetworkInfo UNWifi False
  networkDelay a 100000
  setUserNetworkInfo a $ UserNetworkInfo UNWifi False
  setUserNetworkInfo a $ UserNetworkInfo UNWifi True
  noNetworkDelay a
  setUserNetworkInfo a $ UserNetworkInfo UNWifi False -- ingnored
  noNetworkDelay a
  threadDelay 100000
  setUserNetworkInfo a $ UserNetworkInfo UNWifi False
  networkDelay a 100000
  setUserNetworkInfo a $ UserNetworkInfo UNNone False
  networkDelay a 100000
  setUserNetworkInfo a $ UserNetworkInfo UNWifi True
  setUserNetworkInfo a $ UserNetworkInfo UNNone False -- ingnored
  noNetworkDelay a
  where
    aCfg = agentCfg {userNetworkInterval = 100000, userOfflineDelay = 0.1}

testResumeMultipleThreads :: HasTestEnv => IO ()
testResumeMultipleThreads = withAgent 1 aCfg initAgentServers testDB $ \a -> do
  noNetworkDelay a
  setUserNetworkInfo a $ UserNetworkInfo UNNone False
  vs <-
    replicateM 50000 $ do
      v <- newEmptyTMVarIO
      void . forkIO $ waitNetwork a >>= atomically . putTMVar v
      pure v
  threadDelay 1000000
  setUserNetworkInfo a $ UserNetworkInfo UNCellular True
  ts <- mapM (atomically . readTMVar) vs
  -- print $ minimum ts
  -- print $ maximum ts
  -- print $ sum ts `div` fromIntegral (length ts)
  let average = sum ts `div` fromIntegral (length ts)
  average < 3000000 `shouldBe` True
  maximum ts < 4000000 `shouldBe` True
  where
    aCfg = agentCfg {userOfflineDelay = 0}

testServerQueueInfo :: HasTestEnv => IO ()
testServerQueueInfo = do
  withAgentClients2 $ \alice bob -> runRight_ $ do
    (bobId, cReq) <- createConnection alice 1 True SCMInvitation Nothing SMSubscribe
    liftIO $ threadDelay 200000
    checkEmptyQ alice bobId False
    (aliceId, sqSecured) <- joinConnection bob 1 True cReq "bob's connInfo" SMSubscribe
    liftIO $ sqSecured `shouldBe` True
    ("", _, CONF confId _ "bob's connInfo") <- get alice
    liftIO $ threadDelay 200000
    checkEmptyQ alice bobId True -- secured by sender
    allowConnection alice bobId confId "alice's connInfo"
    get alice ##> ("", bobId, CON)
    get bob ##> ("", aliceId, INFO "alice's connInfo")
    get bob ##> ("", aliceId, CON)
    liftIO $ threadDelay 200000
    checkEmptyQ alice bobId True
    checkEmptyQ bob aliceId True
    let msgId = 2
    (msgId', PQEncOn) <- A.sendMessage alice bobId PQEncOn SMP.noMsgFlags "hello"
    liftIO $ msgId' `shouldBe` msgId
    get alice ##> ("", bobId, SENT msgId)
    liftIO $ threadDelay 200000
    Just srvMsgId <- checkMsgQ bob aliceId 1
    get bob =##> \case
      ("", c, MSG MsgMeta {integrity = MsgOk, broker = (smId, _), recipient = (mId, _), pqEncryption = PQEncOn} _ "hello") ->
        c == aliceId && decodeLatin1 (B64.encode $ SMP.unMsgId smId) == srvMsgId && mId == msgId
      _ -> False
    ackMessage bob aliceId msgId Nothing
    liftIO $ threadDelay 200000
    checkEmptyQ bob aliceId True
    (msgId1, PQEncOn) <- A.sendMessage alice bobId PQEncOn SMP.noMsgFlags "hello 1"
    get alice ##> ("", bobId, SENT msgId1)
    Just _ <- checkMsgQ bob aliceId 1
    (msgId2, PQEncOn) <- A.sendMessage alice bobId PQEncOn SMP.noMsgFlags "hello 2"
    get alice ##> ("", bobId, SENT msgId2)
    (msgId3, PQEncOn) <- A.sendMessage alice bobId PQEncOn SMP.noMsgFlags "hello 3"
    get alice ##> ("", bobId, SENT msgId3)
    (msgId4, PQEncOn) <- A.sendMessage alice bobId PQEncOn SMP.noMsgFlags "hello 4"
    get alice ##> ("", bobId, SENT msgId4)
    Just _ <- checkMsgQ bob aliceId 4
    (msgId5, PQEncOn) <- A.sendMessage alice bobId PQEncOn SMP.noMsgFlags "hello: quota exceeded"
    liftIO $ threadDelay 200000
    Just _ <- checkMsgQ bob aliceId 5
    get bob =##> \case ("", c, Msg' mId PQEncOn "hello 1") -> c == aliceId && mId == msgId1; _ -> False
    ackMessage bob aliceId msgId1 Nothing
    liftIO $ threadDelay 200000
    Just _ <- checkMsgQ bob aliceId 4
    get bob =##> \case ("", c, Msg' mId PQEncOn "hello 2") -> c == aliceId && mId == msgId2; _ -> False
    ackMessage bob aliceId msgId2 Nothing
    get bob =##> \case ("", c, Msg' mId PQEncOn "hello 3") -> c == aliceId && mId == msgId3; _ -> False
    ackMessage bob aliceId msgId3 Nothing
    liftIO $ threadDelay 200000
    Just _ <- checkMsgQ bob aliceId 2
    get bob =##> \case ("", c, Msg' mId PQEncOn "hello 4") -> c == aliceId && mId == msgId4; _ -> False
    ackMessage bob aliceId msgId4 Nothing
    liftIO $ threadDelay 200000
    get alice ##> ("", bobId, QCONT)
    get alice ##> ("", bobId, SENT msgId5)
    Just _ <- checkMsgQ bob aliceId 1 -- the one that did not fit now accepted
    liftIO $ threadDelay 200000
    Just _srvMsgId <- checkQ bob aliceId True (Just QNoSub) 1 (Just MTMessage)
    get bob =##> \case ("", c, Msg' mId PQEncOn "hello: quota exceeded") -> c == aliceId && mId == msgId5 + 1; _ -> False
    ackMessage bob aliceId (msgId5 + 1) Nothing
    liftIO $ threadDelay 200000
    checkEmptyQ bob aliceId True
    pure ()
  where
    checkEmptyQ c cId qiSnd' = do
      r <- checkQ c cId qiSnd' (Just QNoSub) 0 Nothing
      liftIO $ r `shouldBe` Nothing
    checkMsgQ c cId qiSize' = do
      r <- checkQ c cId True (Just QNoSub) qiSize' (Just MTMessage)
      liftIO $ isJust r `shouldBe` True
      pure r
    checkQ c cId qiSnd' qiSubThread_ qiSize' msgType_ = do
      ServerQueueInfo {info = QueueInfo {qiSnd, qiNtf, qiSub, qiSize, qiMsg}} <- getConnectionQueueInfo c NRMInteractive cId
      liftIO $ do
        qiSnd `shouldBe` qiSnd'
        qiNtf `shouldBe` False
        qSubThread <$> qiSub `shouldBe` qiSubThread_
        qiSize `shouldBe` qiSize'
        msgId_ <- forM qiMsg $ \MsgInfo {msgId, msgType} -> msgId <$ (Just msgType `shouldBe` msgType_)
        qDelivered <$> qiSub `shouldBe` Just msgId_
        pure msgId_

testClientNotice :: (HasCallStack, HasTestEnv) => (ASrvTransport, AStoreType) -> IO ()
testClientNotice ps = do
  withAgent 1 agentCfg initAgentServers testDB $ \c -> do
    (cId, _) <- withSmpServerStoreLogOn ps testPort $ \_ -> runRight $
      A.createConnection c NRMInteractive 1 True True SCMContact Nothing Nothing IKPQOn False SMSubscribe
    ("", "", DOWN _ [_]) <- nGet c

    addNotice c cId $ Just 1

    (cId', _) <- withSmpServerStoreLogOn ps testPort $ \_ -> do
      subscribedWithErrors c 1
      testNotice c True
      threadDelay 1000000
      runRight $ A.createConnection c NRMInteractive 1 True True SCMContact Nothing Nothing IKPQOn False SMSubscribe
    ("", "", DOWN _ [_]) <- nGet c

    addNotice c cId' $ Just 1

    (cId'', _) <- withSmpServerStoreLogOn ps testPort $ \_ -> do
      subscribedWithErrors c 1
      testNotice c True
      threadDelay 1000000
      testNotice c True
      threadDelay 1000000
      runRight $ A.createConnection c NRMInteractive 1 True True SCMContact Nothing Nothing IKPQOn False SMSubscribe

    addNotice c cId'' $ Just 1

  withAgent 1 agentCfg initAgentServers testDB $ \c -> do
    (cId3, _) <- withSmpServerStoreLogOn ps testPort $ \_ -> do
      runRight_ $ subscribeAllConnections c False Nothing
      subscribedWithErrors c 3
      testNotice c True
      threadDelay 2000000
      testNotice c True
      threadDelay 1000000
      runRight $ A.createConnection c NRMInteractive 1 True True SCMContact Nothing Nothing IKPQOn False SMSubscribe
    ("", "", DOWN _ [_]) <- nGet c

    addNotice c cId3 Nothing

    withSmpServerStoreLogOn ps testPort $ \_ -> do
      subscribedWithErrors c 1
      testNotice c False

    removeNotice c cId3

  withAgent 1 agentCfg initAgentServers testDB $ \c -> do
    withSmpServerStoreLogOn ps testPort $ \_ -> do
      runRight_ $ subscribeAllConnections c False Nothing
      subscribedWithErrors c 4
      void $ runRight $ A.createConnection c NRMInteractive 1 True True SCMContact Nothing Nothing IKPQOn False SMSubscribe
  where
    addNotice c cId ttl = logNotice c cId $ Just ClientNotice {ttl}
    removeNotice c cId = logNotice c cId Nothing
    logNotice :: AgentClient -> ConnId -> Maybe ClientNotice -> IO ()
    logNotice c cId notice = do
      Right (SomeConn _ (ContactConnection _ RcvQueue {rcvId})) <- withTransaction (store $ agentEnv c) (`getConn` cId)
      withFile testStoreLogFile AppendMode $ \h -> B.hPutStrLn h $ strEncode $ BlockQueue rcvId $ SMP.BlockingInfo SMP.BRContent notice
    subscribedWithErrors c n = do
      ("", "", ERRS errs) <- nGet c
      length errs `shouldBe` n
      forM_ errs $ \case
        (_, SMP _  (BLOCKED _)) -> pure ()
        r -> expectationFailure $ "unexpected event: " <> show r
    testNotice :: HasCallStack => AgentClient -> Bool -> IO ()
    testNotice c willExpire = do
      NOTICE "localhost" False expiresAt_ <- runLeft $ A.createConnection c NRMInteractive 1 True True SCMContact Nothing Nothing IKPQOn False SMSubscribe
      isJust expiresAt_ `shouldBe` willExpire

noNetworkDelay :: AgentClient -> IO ()
noNetworkDelay a = do
  d <- waitNetwork a
  unless (d < 10000) $ expectationFailure $ "expected no delay, d = " <> show d

networkDelay :: AgentClient -> Int64 -> IO ()
networkDelay a d' = do
  d <- waitNetwork a
  unless (d' - 1000 < d && d < d' + 15000) $ expectationFailure $ "expected delay " <> show d' <> ", d = " <> show d

waitNetwork :: AgentClient -> IO Int64
waitNetwork a = do
  t <- getCurrentTime
  waitForUserNetwork a
  t' <- getCurrentTime
  pure $ diffToMicroseconds $ diffUTCTime t' t

exchangeGreetings :: HasCallStack => AgentClient -> ConnId -> AgentClient -> ConnId -> ExceptT AgentErrorType IO ()
exchangeGreetings = exchangeGreetings_ PQEncOn

exchangeGreetings_ :: HasCallStack => PQEncryption -> AgentClient -> ConnId -> AgentClient -> ConnId -> ExceptT AgentErrorType IO ()
exchangeGreetings_ pqEnc = exchangeGreetingsMsgId_ pqEnc 2

exchangeGreetingsMsgId :: HasCallStack => Int64 -> AgentClient -> ConnId -> AgentClient -> ConnId -> ExceptT AgentErrorType IO ()
exchangeGreetingsMsgId = exchangeGreetingsMsgId_ PQEncOn

exchangeGreetingsMsgId_ :: HasCallStack => PQEncryption -> Int64 -> AgentClient -> ConnId -> AgentClient -> ConnId -> ExceptT AgentErrorType IO ()
exchangeGreetingsMsgId_ pqEnc msgId = exchangeGreetingsViaProxyMsgId_ False pqEnc msgId msgId

exchangeGreetingsViaProxy :: HasCallStack => Bool -> AgentClient -> ConnId -> AgentClient -> ConnId -> ExceptT AgentErrorType IO ()
exchangeGreetingsViaProxy viaProxy = exchangeGreetingsViaProxyMsgId_ viaProxy PQEncOn 2 2

exchangeGreetingsViaProxyMsgId_ :: HasCallStack => Bool -> PQEncryption -> Int64 -> Int64 -> AgentClient -> ConnId -> AgentClient -> ConnId -> ExceptT AgentErrorType IO ()
exchangeGreetingsViaProxyMsgId_ viaProxy pqEnc aMsgId bMsgId alice bobId bob aliceId = do
  msgId1 <- A.sendMessage alice bobId pqEnc SMP.noMsgFlags "hello"
  liftIO $ msgId1 `shouldBe` (aMsgId, pqEnc)
  get alice =##> \case ("", c, A.SENT mId srv_) -> c == bobId && mId == aMsgId && viaProxy == isJust srv_; _ -> False
  if aMsgId <= bMsgId
    then get bob =##> \case ("", c, Msg' mId pq "hello") -> c == aliceId && mId == bMsgId && pq == pqEnc; _ -> False
    else get bob =##> \case ("", c, MsgErr' mId (MsgSkipped 2 _) pq "hello") -> c == aliceId && mId == bMsgId && pq == pqEnc; _ -> False
  ackMessage bob aliceId bMsgId Nothing
  msgId2 <- A.sendMessage bob aliceId pqEnc SMP.noMsgFlags "hello too"
  let aMsgId' = aMsgId + 1
      bMsgId' = bMsgId + 1
  liftIO $ msgId2 `shouldBe` (bMsgId', pqEnc)
  get bob =##> \case ("", c, A.SENT mId srv_) -> c == aliceId && mId == bMsgId' && viaProxy == isJust srv_; _ -> False
  if aMsgId >= bMsgId
    then get alice =##> \case ("", c, Msg' mId pq "hello too") -> c == bobId && mId == aMsgId' && pq == pqEnc; _ -> False
    else get alice =##> \case ("", c, MsgErr' mId (MsgSkipped 2 _) pq "hello too") -> c == bobId && mId == aMsgId' && pq == pqEnc; _ -> False
  ackMessage alice bobId aMsgId' Nothing

exchangeGreetingsMsgIds :: HasCallStack => AgentClient -> ConnId -> Int64 -> AgentClient -> ConnId -> Int64 -> ExceptT AgentErrorType IO ()
exchangeGreetingsMsgIds alice bobId aliceMsgId bob aliceId bobMsgId = do
  msgId1 <- sendMessage alice bobId SMP.noMsgFlags "hello"
  liftIO $ msgId1 `shouldBe` aliceMsgId
  get alice ##> ("", bobId, SENT aliceMsgId)
  get bob =##> \case ("", c, Msg "hello") -> c == aliceId; _ -> False
  ackMessage bob aliceId bobMsgId Nothing
  msgId2 <- sendMessage bob aliceId SMP.noMsgFlags "hello too"
  let aliceMsgId' = aliceMsgId + 1
      bobMsgId' = bobMsgId + 1
  liftIO $ msgId2 `shouldBe` bobMsgId'
  get bob ##> ("", aliceId, SENT bobMsgId')
  get alice =##> \case ("", c, Msg "hello too") -> c == bobId; _ -> False
  ackMessage alice bobId aliceMsgId' Nothing

newtype InternalException e = InternalException {unInternalException :: e}
  deriving (Eq, Show)

instance Exception e => Exception (InternalException e)

instance Exception e => MonadUnliftIO (ExceptT e IO) where
  {-# INLINE withRunInIO #-}
  withRunInIO :: ((forall a. ExceptT e IO a -> IO a) -> IO b) -> ExceptT e IO b
  withRunInIO inner =
    ExceptT . fmap (first unInternalException) . try $
      withRunInIO $ \run ->
        inner $ run . (either (throwIO . InternalException) pure <=< runExceptT)
