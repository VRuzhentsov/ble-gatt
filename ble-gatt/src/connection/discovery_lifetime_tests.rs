//! Discovery stop barriers over live sightings and real mock GATT.
use crate::{
    drivers::mock::{MockDriver, MockNetwork},
    *,
};
use async_trait::async_trait;
use std::future::Future;
use std::{
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::sync::{mpsc, Notify, Semaphore};
use tokio_stream::StreamExt;

struct Control {
    entered: Notify,
    read_entered: Notify,
    disconnect_entered: Notify,
    scan_dropped: Notify,
    connect_gate: Semaphore,
    read_gate: Semaphore,
    disconnect_gate: Semaphore,
    connects: AtomicUsize,
    native_calls: AtomicUsize,
    connect_finished: AtomicBool,
    read_finished: AtomicBool,
    disconnected: AtomicBool,
    disconnect_failure: AtomicBool,
    cancelled: AtomicBool,
}
impl Default for Control {
    fn default() -> Self {
        Self {
            entered: Notify::new(),
            read_entered: Notify::new(),
            disconnect_entered: Notify::new(),
            scan_dropped: Notify::new(),
            connect_gate: Semaphore::new(0),
            read_gate: Semaphore::new(0),
            disconnect_gate: Semaphore::new(0),
            native_calls: AtomicUsize::new(0),
            connects: AtomicUsize::new(0),
            connect_finished: AtomicBool::new(false),
            read_finished: AtomicBool::new(false),
            disconnected: AtomicBool::new(false),
            disconnect_failure: AtomicBool::new(false),
            cancelled: AtomicBool::new(false),
        }
    }
}
struct Pending(Arc<Control>, bool);
impl Drop for Pending {
    fn drop(&mut self) {
        if !self.1 {
            self.0.cancelled.store(true, SeqCst);
        }
    }
}
struct Scan {
    receiver: mpsc::UnboundedReceiver<Result<DiscoveredPeer>>,
    control: Arc<Control>,
}
impl tokio_stream::Stream for Scan {
    type Item = Result<DiscoveredPeer>;
    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.receiver.poll_recv(cx)
    }
}
impl Drop for Scan {
    fn drop(&mut self) {
        self.control.scan_dropped.notify_one();
    }
}
struct ProbeDriver {
    inner: MockDriver,
    control: Arc<Control>,
    scan: Mutex<std::collections::VecDeque<mpsc::UnboundedReceiver<Result<DiscoveredPeer>>>>,
    peer: PeerAddress,
}
struct Native {
    inner: Box<dyn GattConnection>,
    control: Arc<Control>,
}
#[async_trait]
impl GattConnection for Native {
    fn peer(&self) -> PeerAddress {
        self.inner.peer()
    }
    fn session(&self) -> Option<u64> {
        self.inner.session()
    }
    fn att_mtu(&self) -> u16 {
        self.inner.att_mtu()
    }
    async fn read(&mut self, c: CharacteristicUuid) -> Result<Vec<u8>> {
        self.control.read_entered.notify_one();
        let mut pending = Pending(self.control.clone(), false);
        self.control.read_gate.acquire().await.unwrap().forget();
        let value = self.inner.read(c).await;
        self.control.read_finished.store(true, SeqCst);
        pending.1 = true;
        value
    }
    async fn write_with_type(
        &mut self,
        c: CharacteristicUuid,
        v: Vec<u8>,
        t: WriteType,
    ) -> Result<()> {
        self.inner.write_with_type(c, v, t).await
    }
    async fn subscribe(&mut self, c: CharacteristicUuid) -> Result<BoxStream<Result<Vec<u8>>>> {
        self.inner.subscribe(c).await
    }
    async fn disconnect(&mut self) -> Result<()> {
        self.control.disconnect_entered.notify_one();
        self.control
            .disconnect_gate
            .acquire()
            .await
            .unwrap()
            .forget();
        let result = self.inner.disconnect().await;
        self.control.disconnected.store(true, SeqCst);
        if self.control.disconnect_failure.load(SeqCst) {
            return Err(BleError::Unsupported("gated native cleanup refusal".into()));
        }
        result
    }
}
#[async_trait]
impl Driver for ProbeDriver {
    async fn capabilities(&self) -> CapabilityReport {
        self.inner.capabilities().await
    }
    async fn scan(&self, s: ServiceUuid) -> Result<BoxStream<Result<DiscoveredPeer>>> {
        let receiver = self.scan.lock().unwrap().pop_front();
        match receiver {
            Some(receiver) => Ok(Box::pin(Scan {
                receiver,
                control: self.control.clone(),
            })),
            None => self.inner.scan(s).await,
        }
    }
    async fn connect(&self, p: &PeerAddress) -> Result<Box<dyn GattConnection>> {
        self.control.native_calls.fetch_add(1, SeqCst);
        if p != &self.peer || self.control.connects.fetch_add(1, SeqCst) != 0 {
            return self.inner.connect(p).await;
        }
        let mut pending = Pending(self.control.clone(), false);
        self.control.entered.notify_one();
        self.control.connect_gate.acquire().await.unwrap().forget();
        let inner = self.inner.connect(p).await?;
        self.control.connect_finished.store(true, SeqCst);
        pending.1 = true;
        Ok(Box::new(Native {
            inner,
            control: self.control.clone(),
        }))
    }
    async fn advertise(&self, s: GattServiceSpec) -> Result<()> {
        self.inner.advertise(s).await
    }
    fn served_service(&self) -> Option<GattServiceSpec> {
        self.inner.served_service()
    }
    async fn set_characteristic_value(&self, c: CharacteristicUuid, v: Vec<u8>) -> Result<()> {
        self.inner.set_characteristic_value(c, v).await
    }
    async fn set_advertising_enabled(&self, v: bool) -> Result<()> {
        self.inner.set_advertising_enabled(v).await
    }
    async fn stop_advertising(&self) -> Result<()> {
        self.inner.stop_advertising().await
    }
    async fn notify(&self, c: CharacteristicUuid, v: Vec<u8>) -> Result<()> {
        self.inner.notify(c, v).await
    }
    async fn notify_peer(
        &self,
        p: &PeerAddress,
        s: Option<u64>,
        c: CharacteristicUuid,
        v: Vec<u8>,
    ) -> Result<()> {
        self.inner.notify_peer(p, s, c, v).await
    }
    async fn disconnect_peer(&self, p: &PeerAddress, s: Option<u64>) -> Result<()> {
        self.inner.disconnect_peer(p, s).await
    }
    async fn notify_max_len(&self, p: &PeerAddress, s: Option<u64>) -> Option<usize> {
        self.inner.notify_max_len(p, s).await
    }
    fn events(&self) -> BoxStream<GattEvent> {
        self.inner.events()
    }
    fn lifecycle_events(&self) -> BoxStream<GattEvent> {
        self.inner.lifecycle_events()
    }
}
fn config() -> PeerLinkConfig {
    let mut cfg = datagram::DatagramConfig::new(
        ServiceUuid(uuid::Uuid::from_u128(11)),
        CharacteristicUuid(uuid::Uuid::from_u128(12)),
    );
    cfg.fast_advertisement_company = Some(0xffff);
    cfg.advertised_manufacturer_data.insert(0xffff, vec![1]);
    cfg.advertised_local_name = Some("readable name".into());
    PeerLinkConfig::new(cfg)
}
async fn entered(notify: &Notify) {
    tokio::time::timeout(Duration::from_secs(2), notify.notified())
        .await
        .expect("actual native operation entered");
}
async fn pending(future: std::pin::Pin<&mut impl std::future::Future>) {
    let mut future = future;
    std::future::poll_fn(|cx| {
        assert!(
            future.as_mut().poll(cx).is_pending(),
            "discovery stop returned before the admitted probe and native cleanup finished"
        );
        std::task::Poll::Ready(())
    })
    .await;
}
async fn connected(
    local: &PeerLink,
    remote: &PeerLink,
    address: &str,
) -> (PeerChannel, PeerChannel) {
    let mut incoming = remote.incoming().unwrap();
    remote.set_advertising(true).await.unwrap();
    let request = local.request(&PeerAddress(address.into())).await.unwrap();
    let (left, right) = tokio::join!(request.accept(), async {
        incoming.next().await.unwrap().accept().await
    });
    (left.unwrap(), right.unwrap())
}
async fn preservation(completion: bool) {
    let network = MockNetwork::new();
    let caps = CapabilityReport {
        central: true,
        peripheral: true,
    };
    let address = PeerAddress("probe-remote".into());
    let remote = PeerLink::with_driver(
        Arc::new(MockDriver::new(address.clone(), network.clone(), caps)),
        config(),
    );
    let mut incoming = remote.incoming().unwrap();
    remote.set_advertising(true).await.unwrap();
    let inner = MockDriver::new(PeerAddress("probe-local".into()), network.clone(), caps);
    let fast = inner
        .scan(config().datagram.service)
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap();
    let mut sighting = fast.clone();
    if !completion {
        sighting.manufacturer_data.clear();
        sighting.service_data.clear();
        sighting.name = None;
    }
    let (sender, receiver) = mpsc::unbounded_channel();
    let control = Arc::new(Control::default());
    let driver = Arc::new(ProbeDriver {
        inner,
        control: control.clone(),
        scan: Mutex::new([receiver].into()),
        peer: address.clone(),
    });
    let owner = PeerLink::with_driver(driver, config());
    let other = PeerLink::with_driver(
        Arc::new(MockDriver::new(
            PeerAddress("other".into()),
            network.clone(),
            caps,
        )),
        config(),
    );
    let (other_local, other_remote) = connected(&owner, &other, "other").await;
    owner.set_advertising(true).await.unwrap();
    let mut local_incoming = owner.incoming().unwrap();
    let inbound = PeerLink::with_driver(
        Arc::new(MockDriver::new(
            PeerAddress("inbound".into()),
            network,
            caps,
        )),
        config(),
    );
    let discovery = owner.discover().await.unwrap();
    sender.send(Ok(sighting)).unwrap();
    entered(&control.entered).await;
    assert_eq!(control.connects.load(SeqCst), 1);
    if completion {
        control.connect_gate.add_permits(1);
        entered(&control.read_entered).await;
    }
    let mut stop = Box::pin(discovery.stop());
    // Poll once to submit stop, then a worker round-trip establishes dispatch.
    let early =
        std::future::poll_fn(|cx| std::task::Poll::Ready(stop.as_mut().poll(cx).is_ready())).await;
    owner
        .disconnect(EndpointId::from_bytes([0; 16]))
        .await
        .unwrap();
    let cancelled_before_release = control.cancelled.load(SeqCst);
    if !early {
        entered(&control.scan_dropped).await;
        assert!(
            sender.is_closed(),
            "stop must remove this scope's live native scan"
        );
        assert_eq!(control.connects.load(SeqCst), 1);
        pending(stop.as_mut()).await;
        other_remote.send(vec![41]).await.unwrap();
        assert_eq!(other_local.recv().await.unwrap().unwrap(), vec![41]);
        // The local advertisement and independent incoming server remain usable during drain.
        let outgoing = inbound
            .request(&PeerAddress("probe-local".into()))
            .await
            .unwrap();
        let request = local_incoming.next().await.unwrap();
        let (left, right) = tokio::join!(outgoing.accept(), request.accept());
        let left = left.unwrap();
        let right = right.unwrap();
        left.send(vec![42]).await.unwrap();
        assert_eq!(right.recv().await.unwrap().unwrap(), vec![42]);
        if !completion {
            control.connect_gate.add_permits(1);
            entered(&control.read_entered).await;
            pending(stop.as_mut()).await;
        }
        control.read_gate.add_permits(1);
        entered(&control.disconnect_entered).await;
        assert!(!control.disconnected.load(SeqCst));
        pending(stop.as_mut()).await;
        assert_eq!(control.connects.load(SeqCst), 1);
        other_local.send(vec![43]).await.unwrap();
        assert_eq!(other_remote.recv().await.unwrap().unwrap(), vec![43]);
    }
    // Always release gates and close owners even when baseline stop returned early.
    control.connect_gate.add_permits(1);
    control.read_gate.add_permits(1);
    control.disconnect_gate.add_permits(1);
    let result = if early {
        Ok(())
    } else {
        tokio::time::timeout(Duration::from_secs(2), stop)
            .await
            .unwrap()
    };
    let finished = control.connect_finished.load(SeqCst)
        && control.read_finished.load(SeqCst)
        && control.disconnected.load(SeqCst);
    if !early {
        // The real outgoing request begins only after matching native disconnect returned.
        let outgoing = owner.request(&address).await.unwrap();
        let request = incoming.next().await.unwrap();
        let (left, right) = tokio::join!(outgoing.accept(), request.accept());
        let left = left.unwrap();
        let right = right.unwrap();
        left.send(vec![44]).await.unwrap();
        assert_eq!(right.recv().await.unwrap().unwrap(), vec![44]);
        right.send(vec![45]).await.unwrap();
        assert_eq!(left.recv().await.unwrap().unwrap(), vec![45]);
        assert_eq!(control.connects.load(SeqCst), 2);
        let mut resumed = owner.discover().await.unwrap();
        assert!(resumed.next().await.unwrap().is_ok());
        resumed.stop().await.unwrap();
    }
    owner.close().await.unwrap();
    remote.close().await.unwrap();
    other.close().await.unwrap();
    inbound.close().await.unwrap();
    assert!(!early && !cancelled_before_release && finished, "discovery stop cancelled or bypassed admitted probe/cleanup: completion={completion} early={early} cancelled={cancelled_before_release} finished={finished}");
    result.unwrap();
}
#[tokio::test]
async fn discovery_stop_preserves_pending_initial_connect() {
    preservation(false).await;
}
#[tokio::test]
async fn discovery_stop_preserves_pending_completion_read() {
    preservation(true).await;
}

struct Fixture {
    owner: Arc<PeerLink>,
    driver: Arc<ProbeDriver>,
    remote: Arc<PeerLink>,
    control: Arc<Control>,
    sender: mpsc::UnboundedSender<Result<DiscoveredPeer>>,
    discovery: Option<Discovery>,
    sighting: DiscoveredPeer,
    raw_sender: mpsc::UnboundedSender<Result<DiscoveredPeer>>,
    raw_scan: BoxStream<Result<DiscoveredPeer>>,
}
impl Fixture {
    async fn initial() -> Self {
        Self::with_mismatched_record(None).await
    }
    async fn with_mismatched_record(completion: Option<bool>) -> Self {
        let network = MockNetwork::new();
        let caps = CapabilityReport {
            central: true,
            peripheral: true,
        };
        let peer = PeerAddress("probe-remote".into());
        let remote = PeerLink::with_driver(
            Arc::new(MockDriver::new(peer.clone(), network.clone(), caps)),
            config(),
        );
        remote.set_advertising(true).await.unwrap();
        let inner = MockDriver::new(PeerAddress("fixture-local".into()), network, caps);
        let mut sighting = inner
            .scan(config().datagram.service)
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .unwrap();
        let record = super::managed_codec::RadioRecord::find(
            &sighting,
            config().datagram.service,
            Some(0xffff),
        )
        .expect("real mock advertisement carries the managed record");
        sighting.manufacturer_data.clear();
        sighting.service_data.clear();
        sighting.name = None;
        if let Some(completion) = completion {
            let super::managed_codec::RadioRecord::Fast { hash, tail, .. } = record else {
                panic!("fixture remote must provide a fast advertisement");
            };
            let mut bytes = *remote.endpoint_id().as_bytes();
            bytes[0] ^= 0xff;
            let advertised = EndpointId::from_bytes(bytes);
            assert_ne!(advertised.tag(), remote.endpoint_id().tag());
            if completion {
                sighting.manufacturer_data.insert(
                    0xffff,
                    super::managed_codec::RadioRecord::Fast {
                        hash,
                        endpoint: advertised,
                        tail,
                    }
                    .encode(),
                );
            } else {
                sighting.service_data.insert(
                    config().datagram.service,
                    super::managed_codec::RadioRecord::Header {
                        hash,
                        tag: advertised.tag(),
                    }
                    .encode(),
                );
            }
        }
        let (sender, receiver) = mpsc::unbounded_channel();
        let control = Arc::new(Control::default());
        let (raw_sender, raw_receiver) = mpsc::unbounded_channel();
        let driver = Arc::new(ProbeDriver {
            inner,
            control: control.clone(),
            scan: Mutex::new([receiver, raw_receiver].into()),
            peer,
        });
        let owner = PeerLink::with_driver(driver.clone(), config());
        let discovery = Some(owner.discover().await.unwrap());
        let raw_scan = driver.scan(config().datagram.service).await.unwrap();
        sender.send(Ok(sighting.clone())).unwrap();
        entered(&control.entered).await;
        Self {
            owner,
            driver,
            remote,
            control,
            sender,
            discovery,
            sighting,
            raw_sender,
            raw_scan,
        }
    }
    async fn close(self) {
        self.control.connect_gate.add_permits(2);
        self.control.read_gate.add_permits(2);
        self.control.disconnect_gate.add_permits(2);
        self.owner.close().await.unwrap();
        self.remote.close().await.unwrap();
    }
}

async fn clean_scope_after_tag_error(fixture: &Fixture) {
    let mut fresh = fixture.owner.discover().await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        let mut named = false;
        while let Some(item) = fresh.next().await {
            let (endpoint, peer) = item.unwrap();
            assert_eq!(endpoint, fixture.remote.endpoint_id());
            named |= peer.name.as_deref() == Some("readable name");
        }
        assert!(
            named,
            "a valid replacement scope must complete readable metadata"
        );
    })
    .await
    .unwrap();
    fresh
        .stop()
        .await
        .expect("the failed scope must not poison a fresh scope");
}

async fn tag_mismatch_stop(completion: bool) {
    let mut fixture = Fixture::with_mismatched_record(Some(completion)).await;
    assert_eq!(fixture.control.connects.load(SeqCst), 1);
    if completion {
        fixture.control.connect_gate.add_permits(1);
        entered(&fixture.control.read_entered).await;
    }
    // Do not consume either fast listings or probe errors from the discovery output.
    let mut stop = Box::pin(fixture.discovery.take().unwrap().stop());
    pending(stop.as_mut()).await;
    fixture
        .owner
        .disconnect(EndpointId::from_bytes([0; 16]))
        .await
        .unwrap();
    entered(&fixture.control.scan_dropped).await;
    if !completion {
        fixture.control.connect_gate.add_permits(1);
        entered(&fixture.control.read_entered).await;
    }
    pending(stop.as_mut()).await;
    fixture.control.read_gate.add_permits(1);
    entered(&fixture.control.disconnect_entered).await;
    assert!(fixture.control.read_finished.load(SeqCst));
    assert!(!fixture.control.disconnected.load(SeqCst));
    pending(stop.as_mut()).await;
    fixture.control.disconnect_gate.add_permits(1);
    let result = tokio::time::timeout(Duration::from_secs(2), stop)
        .await
        .unwrap();
    assert!(fixture.control.connect_finished.load(SeqCst));
    assert!(fixture.control.disconnected.load(SeqCst));
    assert!(!fixture.control.cancelled.load(SeqCst));
    clean_scope_after_tag_error(&fixture).await;
    fixture.close().await;
    assert!(matches!(&result, Err(BleError::Protocol(message)) if message == "the readable endpoint does not match the advertised one"),
        "endpoint-tag mismatch must fail scoped stop after actual Disconnect, without consuming results: completion={completion} result={result:?}");
}

#[tokio::test]
async fn discovery_stop_rejects_initial_endpoint_tag_mismatch() {
    tag_mismatch_stop(false).await;
}

#[tokio::test]
async fn discovery_stop_rejects_completion_endpoint_tag_mismatch() {
    tag_mismatch_stop(true).await;
}

#[tokio::test]
async fn discovery_stop_rejects_filtered_completion_endpoint_tag_mismatch() {
    let mut fixture = Fixture::with_mismatched_record(Some(true)).await;
    fixture.control.connect_gate.add_permits(1);
    entered(&fixture.control.read_entered).await;
    fixture.control.read_gate.add_permits(1);
    entered(&fixture.control.disconnect_entered).await;
    fixture.control.disconnect_gate.add_permits(1);
    tokio::time::timeout(Duration::from_secs(2), async {
        while !fixture.control.disconnected.load(SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    // Change the tracked key to the real advertisement. Its second probe cannot
    // start until the first Probe outcome has released the same address.
    // The first error is either a silent completion failure or filtered by the
    // newer key, never a prerequisite stream item for stop error propagation.
    let valid = fixture
        .driver
        .inner
        .scan(config().datagram.service)
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap();
    fixture.sender.send(Ok(valid)).unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while fixture.control.connects.load(SeqCst) < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the next same-address probe proves the first outcome was dispatched");
    let result = fixture.discovery.take().unwrap().stop().await;
    clean_scope_after_tag_error(&fixture).await;
    fixture.close().await;
    assert!(
        matches!(&result, Err(BleError::Protocol(message)) if message == "the readable endpoint does not match the advertised one"),
        "filtered completion validation failure must remain a scope failure: result={result:?}"
    );
}

#[tokio::test]
async fn discovery_stop_linearizes_before_queued_candidate_and_tick_admission() {
    let mut fixture = Fixture::initial().await;
    let mut stop = Box::pin(fixture.discovery.take().unwrap().stop());
    pending(stop.as_mut()).await;
    let mut late = fixture.sighting.clone();
    late.address = PeerAddress("late-candidate".into());
    // Queue another initial candidate concurrently with the stop command.
    // Even if its sighting wins first, the stop clears its grace-period admission.
    let _ = fixture.sender.send(Ok(late));
    fixture
        .owner
        .disconnect(EndpointId::from_bytes([0; 16]))
        .await
        .unwrap();
    entered(&fixture.control.scan_dropped).await;
    assert_eq!(fixture.control.native_calls.load(SeqCst), 1);
    fixture
        .raw_sender
        .send(Ok(fixture.sighting.clone()))
        .unwrap();
    assert_eq!(
        fixture.raw_scan.next().await.unwrap().unwrap().address,
        fixture.sighting.address
    );
    assert!(
        !fixture.raw_sender.is_closed(),
        "another live scan user must survive this scoped stop"
    );
    assert!(matches!(
        fixture.owner.discover().await,
        Err(BleError::AdapterBusy(_))
    ));
    fixture.control.connect_gate.add_permits(1);
    entered(&fixture.control.read_entered).await;
    fixture.control.read_gate.add_permits(1);
    entered(&fixture.control.disconnect_entered).await;
    pending(stop.as_mut()).await;
    fixture.control.disconnect_gate.add_permits(1);
    tokio::time::timeout(Duration::from_secs(2), stop)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fixture.control.native_calls.load(SeqCst), 1);
    fixture.close().await;
}

#[tokio::test]
async fn discovery_stop_propagates_native_cleanup_failure_after_its_gate() {
    let mut fixture = Fixture::initial().await;
    fixture.control.disconnect_failure.store(true, SeqCst);
    let mut stop = Box::pin(fixture.discovery.take().unwrap().stop());
    pending(stop.as_mut()).await;
    fixture.control.connect_gate.add_permits(1);
    entered(&fixture.control.read_entered).await;
    fixture.control.read_gate.add_permits(1);
    entered(&fixture.control.disconnect_entered).await;
    pending(stop.as_mut()).await;
    fixture.control.disconnect_gate.add_permits(1);
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), stop)
            .await
            .unwrap(),
        Err(BleError::Unsupported(_))
    ));
    assert!(fixture.control.disconnected.load(SeqCst));
    assert!(matches!(
        fixture.owner.close().await,
        Err(BleError::Unsupported(_))
    ));
    fixture.remote.close().await.unwrap();
}

#[tokio::test]
async fn discovery_drop_during_read_still_awaits_acquired_cleanup_at_owner_close() {
    let mut fixture = Fixture::initial().await;
    fixture.control.connect_gate.add_permits(1);
    entered(&fixture.control.read_entered).await;
    drop(fixture.discovery.take());
    entered(&fixture.control.disconnect_entered).await;
    assert!(fixture.control.cancelled.load(SeqCst));
    let mut close = Box::pin(fixture.owner.close());
    pending(close.as_mut()).await;
    fixture.control.disconnect_gate.add_permits(1);
    tokio::time::timeout(Duration::from_secs(2), close)
        .await
        .unwrap()
        .unwrap();
    assert!(fixture.control.disconnected.load(SeqCst));
    fixture.remote.close().await.unwrap();
}

#[tokio::test]
async fn discovery_drop_still_cancels_pending_connect() {
    let mut fixture = Fixture::initial().await;
    drop(fixture.discovery.take());
    entered(&fixture.control.scan_dropped).await;
    fixture.owner.close().await.unwrap();
    assert!(fixture.control.cancelled.load(SeqCst));
    fixture.remote.close().await.unwrap();
}

#[tokio::test]
async fn discovery_stop_future_drop_still_cancels_pending_connect() {
    let mut fixture = Fixture::initial().await;
    let mut stop = Box::pin(fixture.discovery.take().unwrap().stop());
    pending(stop.as_mut()).await;
    fixture
        .owner
        .disconnect(EndpointId::from_bytes([0; 16]))
        .await
        .unwrap();
    entered(&fixture.control.scan_dropped).await;
    drop(stop);
    fixture.owner.close().await.unwrap();
    assert!(fixture.control.cancelled.load(SeqCst));
    fixture.remote.close().await.unwrap();
}

#[tokio::test]
async fn discovery_stale_stop_cannot_stop_a_replacement_scope() {
    let mut fixture = Fixture::initial().await;
    let mut old = fixture.discovery.take().unwrap();
    fixture.control.connect_gate.add_permits(1);
    fixture.control.read_gate.add_permits(1);
    fixture.control.disconnect_gate.add_permits(1);
    drop(fixture.sender);
    tokio::time::timeout(Duration::from_secs(2), async {
        assert!(old.next().await.unwrap().is_ok());
        assert!(old.next().await.is_none());
    })
    .await
    .unwrap();
    let (sender, receiver) = mpsc::unbounded_channel();
    fixture.driver.scan.lock().unwrap().push_back(receiver);
    let mut replacement = fixture.owner.discover().await.unwrap();
    assert!(matches!(old.stop().await, Err(BleError::AdapterBusy(_))));
    assert!(
        !sender.is_closed(),
        "a stale discovery stop must not drop its replacement's native scan"
    );
    sender
        .send(Err(BleError::Gatt("replacement sighting barrier".into())))
        .unwrap();
    assert!(
        matches!(replacement.next().await, Some(Err(BleError::Gatt(message))) if message == "replacement sighting barrier")
    );
    replacement.stop().await.unwrap();
    fixture
        .raw_sender
        .send(Ok(fixture.sighting.clone()))
        .unwrap();
    assert!(fixture.raw_scan.next().await.unwrap().is_ok());
    fixture.owner.close().await.unwrap();
    fixture.remote.close().await.unwrap();
}

#[tokio::test]
async fn discovery_owner_close_cancels_a_pending_stop_without_stranding_work() {
    let mut fixture = Fixture::initial().await;
    let mut stop = Box::pin(fixture.discovery.take().unwrap().stop());
    pending(stop.as_mut()).await;
    fixture
        .owner
        .disconnect(EndpointId::from_bytes([0; 16]))
        .await
        .unwrap();
    fixture.owner.close().await.unwrap();
    assert!(tokio::time::timeout(Duration::from_secs(1), stop)
        .await
        .unwrap()
        .is_err());
    assert!(fixture.control.cancelled.load(SeqCst));
    fixture.remote.close().await.unwrap();
}
