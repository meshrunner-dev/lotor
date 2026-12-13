package meshcore

import (
	"bytes"
	"context"
	"encoding/binary"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"meshrunner.dev/lotor/internal/config"
	"meshrunner.dev/lotor/internal/correlation"
	"meshrunner.dev/lotor/internal/logging"
	"meshrunner.dev/lotor/internal/origin"
	"meshrunner.dev/lotor/internal/radio"
	"meshrunner.dev/lotor/internal/station"

	mesh "meshrunner.dev/pkg/meshcore"
	"meshrunner.dev/pkg/meshcore/companion"
)

type stationRadio struct {
	transmits     int
	assesses      int
	noise         radio.NoiseFloor
	noiseOK       bool
	assessErr     error
	txStarted     chan struct{}
	txRelease     chan struct{}
	txCorrelation correlation.ID
}

func (*stationRadio) Envelope() radio.Envelope {
	return radio.Envelope{MaxTxPowerSet: true, MaxTxPowerDBm: 22, ChipMinDBm: -9, ChipMaxDBm: 22}
}
func (*stationRadio) Configure(radio.Waveform) error { return nil }
func (*stationRadio) StartReceive() error            { return nil }
func (*stationRadio) Receive(ctx context.Context) (radio.Frame, error) {
	<-ctx.Done()
	return radio.Frame{}, ctx.Err()
}
func (r *stationRadio) NoiseFloor() (radio.NoiseFloor, bool) { return r.noise, r.noiseOK }
func (*stationRadio) NoiseStarved() uint64                   { return 0 }
func (*stationRadio) ChipStats() (radio.ChipStats, bool)     { return radio.ChipStats{}, false }
func (r *stationRadio) Transmit(ctx context.Context, _ []byte, power int8) (radio.TxReport, error) {
	r.transmits++
	r.txCorrelation, _ = correlation.FromContext(ctx)
	if r.txStarted != nil {
		close(r.txStarted)
	}
	if r.txRelease != nil {
		select {
		case <-ctx.Done():
			return radio.TxReport{}, ctx.Err()
		case <-r.txRelease:
		}
	}
	return radio.TxReport{At: time.Now(), Airtime: 100 * time.Millisecond, PowerDBm: power}, nil
}
func (r *stationRadio) AssessChannel(context.Context, float64) (bool, error) {
	r.assesses++
	return false, r.assessErr
}
func (*stationRadio) Airtime(int) time.Duration { return 100 * time.Millisecond }
func (*stationRadio) Close() error              { return nil }

func TestRFGroupMailboxSurvivesRestartAndSync(t *testing.T) {
	store := &memoryStationState{}
	spec := testSpec(t)
	spec.State = store
	built, err := build(spec)
	if err != nil {
		t.Fatal(err)
	}
	svc := requireService(t, built)
	_ = svc.handle(t.Context(), companion.DeviceQuery{TargetVersion: 3})
	secret := [16]byte{1, 2, 3}
	_ = svc.handle(t.Context(), companion.SetChannel{Index: 2, Name: "ops", Secret: secret})
	group, err := mesh.NewGroupChannel(secret[:])
	if err != nil {
		t.Fatal(err)
	}
	packet, err := mesh.BuildGroupDatagram(mesh.PayloadTypeGrpTxt, group,
		mesh.BuildGroupText(time.Unix(1_800_000_000, 0), "bob", "hello"))
	if err != nil {
		t.Fatal(err)
	}
	packet.SetPathHashSizeAndCount(2, 1)
	packet.Path = []byte{4, 5}
	raw, _ := packet.MarshalBinary()
	svc.processRF(t.Context(), radio.Frame{Payload: raw, SNR: 2.25})
	if len(svc.mailbox) != 1 || svc.mailbox[0][0] != byte(companion.ResponseChannelMessageV3) {
		t.Fatalf("mailbox = % X", svc.mailbox)
	}
	svc.processRF(t.Context(), radio.Frame{Payload: raw, SNR: 2.25})
	if len(svc.mailbox) != 1 {
		t.Fatalf("duplicate group message entered mailbox %d times", len(svc.mailbox))
	}

	built, err = build(spec)
	if err != nil {
		t.Fatal(err)
	}
	restored := requireService(t, built)
	responses := restored.handle(t.Context(), companion.SimpleCommand{Kind: companion.CommandSyncNextMessage})
	if len(responses) != 1 {
		t.Fatalf("sync = %#v", responses)
	}
	payload, err := companion.MarshalResponse(responses[0])
	if err != nil || payload[0] != byte(companion.ResponseChannelMessageV3) ||
		!bytes.Equal(payload[4:7], []byte{2, 0x41, mesh.TxtTypePlain}) || string(payload[11:]) != "bob: hello" {
		t.Fatalf("mailbox response = % X, %v", payload, err)
	}
	built, err = build(spec)
	if err != nil {
		t.Fatal(err)
	}
	if got := requireService(t, built).mailbox; len(got) != 0 {
		t.Fatalf("popped mailbox restored: % X", got)
	}
}

func TestAdvertCapacityNotifiesTheCompanion(t *testing.T) {
	buildService := func(t *testing.T) *service {
		t.Helper()
		spec := testSpec(t)
		spec.Config["max_contacts"] = 2
		built, err := build(spec)
		if err != nil {
			t.Fatal(err)
		}
		return requireService(t, built)
	}
	advert := func(t *testing.T, value byte, timestamp int64) (*mesh.Packet, [mesh.PubKeySize]byte) {
		t.Helper()
		peer := testPeer(t, value)
		packet, err := mesh.BuildAdvert(peer, time.Unix(timestamp, 0), &mesh.AdvertData{
			Type: mesh.AdvTypeChat, Name: "peer",
		})
		if err != nil {
			t.Fatal(err)
		}
		packet.SetPathHashSizeAndCount(1, 1)
		packet.Path = []byte{value}
		return packet, peer.PubKey
	}

	t.Run("full", func(t *testing.T) {
		svc := buildService(t)
		for value := byte(1); value <= 2; value++ {
			packet, _ := advert(t, value, 1_800_000_000+int64(value))
			svc.receiveAdvert(t.Context(), packet)
		}
		app := attachApplication(t, svc)
		packet, _ := advert(t, 3, 1_800_000_003)
		got := readPushesAfter(t, app, 2, func() { svc.receiveAdvert(t.Context(), packet) })
		if got[0][0] != byte(companion.PushNewAdvert) ||
			!bytes.Equal(got[1], []byte{byte(companion.PushContactsFull)}) {
			t.Fatalf("full-table pushes = % X", got)
		}
	})

	t.Run("overwrite", func(t *testing.T) {
		svc := buildService(t)
		var oldest [mesh.PubKeySize]byte
		for value := byte(1); value <= 2; value++ {
			packet, publicKey := advert(t, value, 1_800_000_000+int64(value))
			if value == 1 {
				oldest = publicKey
			}
			svc.receiveAdvert(t.Context(), packet)
		}
		_ = svc.handle(t.Context(), companion.SetAutoAddConfig{Flags: 1})
		app := attachApplication(t, svc)
		packet, newest := advert(t, 3, 1_800_000_003)
		got := readPushesAfter(t, app, 2, func() { svc.receiveAdvert(t.Context(), packet) })
		if got[0][0] != byte(companion.PushContactDeleted) || !bytes.Equal(got[0][1:], oldest[:]) {
			t.Fatalf("contact-deleted push = % X", got[0])
		}
		if got[1][0] != byte(companion.PushNewAdvert) || len(got[1]) < 33 ||
			!bytes.Equal(got[1][1:33], newest[:]) {
			t.Fatalf("new-advert push = % X", got[1])
		}
		if contact := svc.contacts[newest].info; contact.PathLen != 0xff {
			t.Fatalf("advert inbound path became contact route: %+v", contact)
		}
	})

	t.Run("manual", func(t *testing.T) {
		svc := buildService(t)
		svc.p.ManualContacts = true
		app := attachApplication(t, svc)
		packet, publicKey := advert(t, 4, 1_800_000_004)
		got := readPushAfter(t, app, func() { svc.receiveAdvert(t.Context(), packet) })
		if got[0] != byte(companion.PushNewAdvert) || len(svc.contacts) != 0 {
			t.Fatalf("manual advert push = % X contacts=%d", got, len(svc.contacts))
		}
		path := svc.handle(t.Context(), companion.GetAdvertPath{PublicKey: publicKey})
		if len(path) != 1 {
			t.Fatalf("manual advert path = %#v", path)
		}
	})
}

func TestFloodedDirectTextQueuesACKPathReturn(t *testing.T) {
	spec := testSpec(t)
	spec.TX = station.TXPolicy{Mode: config.TXShadow, QueueDepth: 4}
	built, err := build(spec)
	if err != nil {
		t.Fatal(err)
	}
	svc := requireService(t, built)
	svc.rfDevice = &stationRadio{}
	svc.duty = radio.NewAirtimeLedger(time.Hour, nil)
	peer, err := mesh.NewLocalIdentity(bytes.NewReader(bytes.Repeat([]byte{11}, 64)))
	if err != nil {
		t.Fatal(err)
	}
	_ = svc.handle(t.Context(), companion.AddUpdateContact{Contact: companion.Contact{
		PublicKey: peer.PubKey, Type: mesh.AdvTypeChat, PathLen: 0xff, Name: "peer",
	}})
	secret, err := peer.SharedSecret(svc.id.PubKey[:])
	if err != nil {
		t.Fatal(err)
	}
	plain := mesh.BuildTextPlaintext(time.Unix(1_800_000_000, 0), mesh.TxtTypePlain, "private")
	packet, err := mesh.BuildDatagram(mesh.PayloadTypeTxtMsg,
		svc.id.PubKey[:mesh.PathHashSize], peer.PubKey[:mesh.PathHashSize], secret, plain)
	if err != nil {
		t.Fatal(err)
	}
	packet.SetPathHashSizeAndCount(1, 2)
	packet.Path = []byte{4, 5}
	raw, _ := packet.MarshalBinary()
	svc.processRF(t.Context(), radio.Frame{Payload: raw})
	item := takeEmission(t, svc)
	if emissionPacket(item).PayloadType() != mesh.PayloadTypePath || !emissionPacket(item).IsRouteFlood() ||
		item.NotBefore.IsZero() {
		t.Fatalf("path reply = %+v", item)
	}
	datagram, err := mesh.ParseDatagram(emissionPacket(item).Payload)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := datagram.Open(secret)
	if err != nil {
		t.Fatal(err)
	}
	returned, err := mesh.DecodePathReturn(opened)
	if err != nil || returned.PathLen != packet.PathLen || !bytes.Equal(returned.Path, packet.Path) ||
		returned.ExtraType != uint8(mesh.PayloadTypeAck) || len(returned.Extra) < 4 ||
		binary.LittleEndian.Uint32(returned.Extra) != mesh.AckCRC(plain, peer.PubKey[:]) {
		t.Fatalf("returned path = %+v, %v", returned, err)
	}
	svc.processRF(t.Context(), radio.Frame{Payload: raw})
	if duplicate, ok := pollEmission(svc); ok {
		t.Fatalf("duplicate text queued another reply: %+v", duplicate)
	}
}

func TestStationAnswersKeepTheirTurnAfterThirtySeconds(t *testing.T) {
	for _, kind := range []string{"ack", "path-return"} {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				spec := testSpec(t)
				spec.TX = station.TXPolicy{Mode: config.TXOnAir, QueueDepth: 4}
				built, err := build(spec)
				if err != nil {
					t.Fatal(err)
				}
				svc := requireService(t, built)
				device := &stationRadio{}
				svc.rfDevice = device
				svc.duty = radio.NewAirtimeLedger(time.Hour, nil)
				svc.p.MultiACKs = 0
				peer, err := mesh.NewLocalIdentity(bytes.NewReader(bytes.Repeat([]byte{8}, 64)))
				if err != nil {
					t.Fatal(err)
				}
				contact := contactEntry{info: companion.Contact{
					PublicKey: peer.PubKey, PathLen: 5, Path: [mesh.MaxPathSize]byte{1, 2, 3, 4, 5},
				}}
				ack := []byte{1, 2, 3, 4}
				if kind == "ack" {
					svc.sendACK(contact, ack)
				} else {
					received := &mesh.Packet{PathLen: 5, Path: []byte{1, 2, 3, 4, 5}}
					svc.sendPathReturn(svc.id, contact, received, ack)
				}

				// A companion's timeout grows with airtime and path length;
				// thirty seconds does not mean its answer has become useless.
				// The reference dispatcher keeps both forms until their turn.
				time.Sleep(31 * time.Second)
				item := takeEmission(t, svc)
				svc.transmit(t.Context(), item)
				if device.transmits != 1 || svc.stats.sent != 1 || !item.Expires.IsZero() {
					t.Fatalf("delayed %s: transmissions=%d, sent=%d, expiry=%s",
						kind, device.transmits, svc.stats.sent, item.Expires)
				}
			})
		})
	}
}

func TestACKPushConfirmsAnExpectedSend(t *testing.T) {
	spec := testSpec(t)
	spec.TX = station.TXPolicy{Mode: config.TXShadow, QueueDepth: 4}
	built, err := build(spec)
	if err != nil {
		t.Fatal(err)
	}
	svc := requireService(t, built)
	svc.rfDevice = &stationRadio{}
	svc.duty = radio.NewAirtimeLedger(time.Hour, nil)
	peer := [32]byte{1, 2, 3}
	_ = svc.handle(t.Context(), companion.AddUpdateContact{Contact: companion.Contact{
		PublicKey: peer, Type: mesh.AdvTypeChat, PathLen: 0xff, Name: "peer",
	}})
	responses := svc.handle(t.Context(), companion.SendText{
		TextType: mesh.TxtTypePlain, UnixSeconds: 1_800_000_000,
		RecipientPrefix: [6]byte{1, 2, 3}, Text: "hello",
	})
	sent, ok := responses[0].(companion.Sent)
	if !ok {
		t.Fatalf("send = %#v", responses)
	}
	_ = takeEmission(t, svc)

	stationSide, appSide := net.Pipe()
	defer stationSide.Close()
	defer appSide.Close()
	svc.mu.Lock()
	svc.client, svc.generation = stationSide, 1
	svc.mu.Unlock()
	writerCtx, cancelWriter := context.WithCancel(t.Context())
	defer cancelWriter()
	go svc.runPushes(writerCtx)
	frames := make(chan [][]byte, 1)
	go func() {
		got := make([][]byte, 0, 2)
		for range 2 {
			frame, readErr := companion.ReadFrame(appSide, companion.ToApplication)
			if readErr != nil {
				return
			}
			got = append(got, frame.Payload)
		}
		frames <- got
	}()
	ack := make([]byte, 4)
	binary.LittleEndian.PutUint32(ack, sent.ExpectedACK)
	packet, err := mesh.BuildAck(ack)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := packet.MarshalBinary()
	svc.processRF(t.Context(), radio.Frame{Payload: raw, SNR: 1, RSSI: -90})
	got := <-frames
	if len(got) != 2 || got[0][0] != byte(companion.PushLogRXData) ||
		got[1][0] != byte(companion.PushSendConfirmed) ||
		binary.LittleEndian.Uint32(got[1][1:5]) != sent.ExpectedACK {
		t.Fatalf("ACK pushes = % X", got)
	}
}

func TestReceivedPathPersistsAndQueuesReciprocal(t *testing.T) {
	store := &memoryStationState{}
	spec := testSpec(t)
	spec.State = store
	spec.TX = station.TXPolicy{Mode: config.TXShadow, QueueDepth: 4}
	built, err := build(spec)
	if err != nil {
		t.Fatal(err)
	}
	svc := requireService(t, built)
	svc.rfDevice = &stationRadio{}
	svc.duty = radio.NewAirtimeLedger(time.Hour, nil)
	peer, err := mesh.NewLocalIdentity(bytes.NewReader(bytes.Repeat([]byte{12}, 64)))
	if err != nil {
		t.Fatal(err)
	}
	_ = svc.handle(t.Context(), companion.AddUpdateContact{Contact: companion.Contact{
		PublicKey: peer.PubKey, Type: mesh.AdvTypeChat, PathLen: 0xff, Name: "peer",
	}})
	secret, _ := peer.SharedSecret(svc.id.PubKey[:])
	packet, err := mesh.BuildPathReturn(svc.id.PubKey[:mesh.PathHashSize],
		peer.PubKey[:mesh.PathHashSize], secret, 2, []byte{9, 10}, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	packet.SetPathHashSizeAndCount(1, 1)
	packet.Path = []byte{7}
	raw, _ := packet.MarshalBinary()
	svc.processRF(t.Context(), radio.Frame{Payload: raw})
	contact := svc.contacts[peer.PubKey].info
	if contact.PathLen != 2 || contact.Path[0] != 9 || contact.Path[1] != 10 || contact.LastModifiedUnix == 0 {
		t.Fatalf("stored contact path = %+v", contact)
	}
	item := takeEmission(t, svc)
	if item.Kind != "station-path-reciprocal" || !emissionPacket(item).IsRouteDirect() ||
		emissionPacket(item).PathLen != 2 || !bytes.Equal(emissionPacket(item).Path, []byte{9, 10}) {
		t.Fatalf("reciprocal = %+v", item)
	}
	restored, err := build(spec)
	if err != nil {
		t.Fatal(err)
	}
	if got := requireService(t, restored).contacts[peer.PubKey].info; got.PathLen != 2 || got.Path[1] != 10 {
		t.Fatalf("restored path = %+v", got)
	}
}

func TestRFDirectTextDecryptsForKnownContact(t *testing.T) {
	built, err := build(testSpec(t))
	if err != nil {
		t.Fatal(err)
	}
	svc := requireService(t, built)
	_ = svc.handle(t.Context(), companion.DeviceQuery{TargetVersion: 3})
	peer, err := mesh.NewLocalIdentity(bytes.NewReader(bytes.Repeat([]byte{7}, 64)))
	if err != nil {
		t.Fatal(err)
	}
	_ = svc.handle(t.Context(), companion.AddUpdateContact{Contact: companion.Contact{
		PublicKey: peer.PubKey, Type: mesh.AdvTypeChat, PathLen: 0xff, Name: "peer",
	}})
	secret, err := peer.SharedSecret(svc.id.PubKey[:])
	if err != nil {
		t.Fatal(err)
	}
	packet, err := mesh.BuildDatagram(mesh.PayloadTypeTxtMsg,
		svc.id.PubKey[:mesh.PathHashSize], peer.PubKey[:mesh.PathHashSize], secret,
		mesh.BuildTextPlaintext(time.Unix(1_800_000_000, 0), mesh.TxtTypePlain, "private"))
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := packet.MarshalBinary()
	svc.processRF(t.Context(), radio.Frame{Payload: raw, SNR: -1.5})
	if len(svc.mailbox) != 1 || svc.mailbox[0][0] != byte(companion.ResponseContactMessageV3) ||
		string(svc.mailbox[0][16:]) != "private" {
		t.Fatalf("direct mailbox = % X", svc.mailbox)
	}
}

func TestLegacyApplicationGetsPreV3MailboxFrames(t *testing.T) {
	built, err := build(testSpec(t))
	if err != nil {
		t.Fatal(err)
	}
	svc := requireService(t, built)
	_ = svc.handle(t.Context(), companion.DeviceQuery{TargetVersion: 2})
	secret := [16]byte{1, 2, 3}
	_ = svc.handle(t.Context(), companion.SetChannel{Index: 2, Name: "ops", Secret: secret})
	group, err := mesh.NewGroupChannel(secret[:])
	if err != nil {
		t.Fatal(err)
	}
	packet, err := mesh.BuildGroupDatagram(mesh.PayloadTypeGrpTxt, group,
		mesh.BuildGroupText(time.Unix(1_800_000_000, 0), "bob", "legacy"))
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := packet.MarshalBinary()
	svc.processRF(t.Context(), radio.Frame{Payload: raw, SNR: 2.25})
	if len(svc.mailbox) != 1 || svc.mailbox[0][0] != byte(companion.ResponseChannelMessage) ||
		string(svc.mailbox[0][8:]) != "bob: legacy" {
		t.Fatalf("legacy mailbox = % X", svc.mailbox)
	}
}

func TestShadowStationConsumesSharedLedgerWithoutKeying(t *testing.T) {
	spec := testSpec(t)
	spec.TX = station.TXPolicy{
		Mode: config.TXShadow, CAD: true, LBTExhausted: config.LBTDrop, QueueDepth: 4,
	}
	built, err := build(spec)
	if err != nil {
		t.Fatal(err)
	}
	svc := requireService(t, built)
	device := &stationRadio{}
	svc.rfDevice = device
	svc.duty = radio.NewAirtimeLedger(time.Hour, nil)
	peer := [32]byte{1, 2, 3}
	_ = svc.handle(t.Context(), companion.AddUpdateContact{Contact: companion.Contact{
		PublicKey: peer, Type: mesh.AdvTypeChat, PathLen: 0xff, Name: "peer",
	}})
	responses := svc.handle(t.Context(), companion.SendText{
		TextType: mesh.TxtTypePlain, UnixSeconds: 1_800_000_000,
		RecipientPrefix: [6]byte{1, 2, 3}, Text: "hello",
	})
	if len(responses) != 1 {
		t.Fatalf("send = %#v", responses)
	}
	item := takeEmission(t, svc)
	svc.transmit(t.Context(), item)
	if device.transmits != 0 || device.assesses != 1 || svc.duty.Usage(time.Now()) != 100*time.Millisecond {
		t.Fatalf("shadow: transmits %d assesses %d usage %s",
			device.transmits, device.assesses, svc.duty.Usage(time.Now()))
	}
	if svc.stats.sent != 1 || svc.stats.sentFlood != 1 || svc.stats.txAir != 100*time.Millisecond {
		t.Fatalf("shadow station stats = %+v", svc.stats)
	}
}

func TestStationReceptionBusyRequeueIsPacedAndKeepsItsBound(t *testing.T) {
	spec := testSpec(t)
	spec.TX = station.TXPolicy{
		Mode: config.TXOnAir, CAD: true, LBTExhausted: config.LBTDrop, QueueDepth: 4,
	}
	built, err := build(spec)
	if err != nil {
		t.Fatal(err)
	}
	svc := requireService(t, built)
	device := &stationRadio{assessErr: radio.ErrBusyReceiving}
	svc.rfDevice = device
	svc.duty = radio.NewAirtimeLedger(time.Hour, nil)
	packet, err := mesh.BuildAck([]byte{1, 2, 3, 4})
	if err != nil {
		t.Fatal(err)
	}
	item := testEmission(t, packet, "station-test")
	now := time.Now()
	svc.transmit(t.Context(), item)
	if device.assesses != 1 || svc.pipeline.Queue.Len() != 1 {
		t.Fatalf("paced requeue: assessments %d queue %d", device.assesses, svc.pipeline.Queue.Len())
	}
	requeued, ok := svc.pipeline.Queue.TakeUntil(t.Context(), now.Add(time.Second))
	if !ok || requeued.BusySince.IsZero() || !requeued.NotBefore.After(now) {
		t.Fatalf("requeued emission = %+v, ok %t", requeued, ok)
	}

	requeued.BusySince = time.Now().Add(-origin.DefaultLBTBound - time.Second)
	svc.transmit(t.Context(), requeued)
	if device.assesses != 2 || svc.pipeline.Queue.Len() != 0 {
		t.Fatalf("exhausted reception retry: assessments %d queue %d", device.assesses, svc.pipeline.Queue.Len())
	}
}

func TestStartedStationTransmitFinishesAfterSessionCancellation(t *testing.T) {
	spec := testSpec(t)
	spec.TX = station.TXPolicy{Mode: config.TXOnAir, QueueDepth: 4}
	built, err := build(spec)
	if err != nil {
		t.Fatal(err)
	}
	svc := requireService(t, built)
	device := &stationRadio{txStarted: make(chan struct{}), txRelease: make(chan struct{})}
	svc.rfDevice = device
	svc.duty = radio.NewAirtimeLedger(time.Hour, nil)
	packet, err := mesh.BuildAck([]byte{1, 2, 3, 4})
	if err != nil {
		t.Fatal(err)
	}
	item := testEmission(t, packet, "station-test")
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		svc.transmit(ctx, item)
		close(done)
	}()
	<-device.txStarted
	cancel()
	select {
	case <-done:
		t.Fatal("started transmit returned before the hardware completed")
	case <-time.After(20 * time.Millisecond):
	}
	close(device.txRelease)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("started transmit did not finish")
	}
	if got := svc.duty.Usage(time.Now()); got != 100*time.Millisecond {
		t.Fatalf("accounted airtime = %s", got)
	}
	if device.txCorrelation != item.Correlation {
		t.Fatalf("radio context correlation = %s, want %s", device.txCorrelation, item.Correlation)
	}
}

func TestStationStatsStayLocalToTheAttachment(t *testing.T) {
	built, err := build(testSpec(t))
	if err != nil {
		t.Fatal(err)
	}
	svc := requireService(t, built)
	svc.startedAt = time.Now().Add(-42 * time.Second)
	svc.rfDevice = &stationRadio{noise: radio.NoiseFloor{DBm: -105.75}, noiseOK: true}
	svc.stats = stationStats{
		received: 11, sent: 7, sentFlood: 3, sentDirect: 4,
		receivedFlood: 5, receivedDirect: 6, receiveErrors: 2,
		txAir: 4*time.Second + 900*time.Millisecond, rxAir: 8*time.Second + 100*time.Millisecond,
		lastRSSIDBm: -91, lastSNRx4: 13,
	}

	responses := svc.handle(t.Context(), companion.GetStats{Type: companion.StatsCore})
	core, ok := responses[0].(companion.CoreStats)
	if !ok || core.UptimeSeconds != 42 || core.QueueLength != 0 || core.BatteryMillivolts != 0 {
		t.Fatalf("core stats = %#v", responses)
	}
	responses = svc.handle(t.Context(), companion.GetStats{Type: companion.StatsRadio})
	rf, ok := responses[0].(companion.RadioStats)
	if !ok || rf.NoiseFloorDBm != -105 || rf.LastRSSIDBm != -91 || rf.LastSNRx4 != 13 ||
		rf.TXAirSeconds != 4 || rf.RXAirSeconds != 8 {
		t.Fatalf("radio stats = %#v", responses)
	}
	responses = svc.handle(t.Context(), companion.GetStats{Type: companion.StatsPackets})
	packets, ok := responses[0].(companion.PacketStats)
	if !ok || packets != (companion.PacketStats{
		Received: 11, Sent: 7, SentFlood: 3, SentDirect: 4,
		ReceivedFlood: 5, ReceivedDirect: 6, ReceiveErrors: 2,
	}) {
		t.Fatalf("packet stats = %#v", responses)
	}
	responses = svc.handle(t.Context(), companion.GetStats{Type: 99})
	if len(responses) != 1 || responses[0] != (companion.ErrorResponse{Code: companion.ErrIllegalArgument}) {
		t.Fatalf("invalid stats response = %#v", responses)
	}
}

func TestStationTextMatchesReferenceLimitsClockAndTimeout(t *testing.T) {
	spec := testSpec(t)
	spec.TX = station.TXPolicy{Mode: config.TXShadow, QueueDepth: 4}
	built, err := build(spec)
	if err != nil {
		t.Fatal(err)
	}
	svc := requireService(t, built)
	svc.rfDevice = &stationRadio{}
	svc.duty = radio.NewAirtimeLedger(time.Hour, nil)
	peer, err := mesh.NewLocalIdentity(bytes.NewReader(bytes.Repeat([]byte{8}, 64)))
	if err != nil {
		t.Fatal(err)
	}
	path := [mesh.MaxPathSize]byte{9, 10}
	_ = svc.handle(t.Context(), companion.AddUpdateContact{Contact: companion.Contact{
		PublicKey: peer.PubKey, Type: mesh.AdvTypeChat, PathLen: 2, Path: path, Name: "peer",
	}})
	responses := svc.handle(t.Context(), companion.SendText{
		TextType: mesh.TxtTypeCLIData, UnixSeconds: 1,
		RecipientPrefix: [6]byte(peer.PubKey[:6]), Text: "status",
	})
	sent, ok := responses[0].(companion.Sent)
	if !ok || sent.Flood || sent.TimeoutMillis != 3_050 || sent.ExpectedACK != 0 {
		t.Fatalf("sent = %#v", responses)
	}
	item := takeEmission(t, svc)
	datagram, err := mesh.ParseDatagram(emissionPacket(item).Payload)
	if err != nil {
		t.Fatal(err)
	}
	secret, err := peer.SharedSecret(svc.id.PubKey[:])
	if err != nil {
		t.Fatal(err)
	}
	plain, err := datagram.Open(secret)
	if err != nil {
		t.Fatal(err)
	}
	message, err := mesh.ParseTextPlaintext(plain)
	if err != nil || message.Timestamp.Unix() == 1 || message.Text != "status" {
		t.Fatalf("CLI plaintext = %+v, %v", message, err)
	}

	tooLong := string(bytes.Repeat([]byte{'x'}, stationMaxText+1))
	responses = svc.handle(t.Context(), companion.SendText{
		TextType: mesh.TxtTypePlain, RecipientPrefix: [6]byte(peer.PubKey[:6]), Text: tooLong,
	})
	if got, _ := companion.MarshalResponse(responses[0]); !bytes.Equal(got,
		[]byte{byte(companion.ResponseError), byte(companion.ErrTableFull)}) {
		t.Fatalf("long text = % X", got)
	}

	_ = svc.handle(t.Context(), companion.AddUpdateContact{Contact: companion.Contact{
		PublicKey: peer.PubKey, Type: mesh.AdvTypeChat, PathLen: 0xff, Name: "peer",
	}})
	responses = svc.handle(t.Context(), companion.SendText{
		TextType: mesh.TxtTypePlain, RecipientPrefix: [6]byte(peer.PubKey[:6]), Text: "flood",
	})
	sent, ok = responses[0].(companion.Sent)
	if !ok || !sent.Flood || sent.TimeoutMillis != 2_100 || sent.ExpectedACK == 0 {
		t.Fatalf("flood sent = %#v", responses)
	}
}

func TestStationGroupTextTruncatesAtTheReferenceBoundary(t *testing.T) {
	spec := testSpec(t)
	spec.TX = station.TXPolicy{Mode: config.TXShadow, QueueDepth: 2}
	built, err := build(spec)
	if err != nil {
		t.Fatal(err)
	}
	svc := requireService(t, built)
	svc.rfDevice = &stationRadio{}
	svc.duty = radio.NewAirtimeLedger(time.Hour, nil)
	secret := [16]byte{1, 2, 3}
	_ = svc.handle(t.Context(), companion.SetChannel{Index: 1, Name: "ops", Secret: secret})
	text := string(bytes.Repeat([]byte{'z'}, stationMaxText+20))
	responses := svc.handle(t.Context(), companion.SendChannelText{
		Channel: 1, TextType: mesh.TxtTypePlain, UnixSeconds: 1_800_000_000, Text: text,
	})
	if got, _ := companion.MarshalResponse(responses[0]); !bytes.Equal(got, []byte{byte(companion.ResponseOK)}) {
		t.Fatalf("send group = % X", got)
	}
	item := takeEmission(t, svc)
	datagram, err := mesh.ParseGroupDatagram(emissionPacket(item).Payload)
	if err != nil {
		t.Fatal(err)
	}
	group, err := mesh.NewGroupChannel(secret[:])
	if err != nil {
		t.Fatal(err)
	}
	plain, err := datagram.Open(group)
	if err != nil {
		t.Fatal(err)
	}
	message, err := mesh.ParseGroupText(plain)
	if err != nil || message.Sender != svc.p.NodeName ||
		len(message.Sender)+2+len(message.Text) != stationMaxText {
		t.Fatalf("group plaintext = %+v, %v", message, err)
	}
}

func TestDryStationRejectsTransmissionWithAnApplicationTerminalError(t *testing.T) {
	core, observed := observer.New(zapcore.DebugLevel)
	spec := testSpec(t)
	spec.Log = zap.New(core)
	built, err := build(spec)
	if err != nil {
		t.Fatal(err)
	}
	svc := requireService(t, built)
	responses := svc.handle(t.Context(), companion.SendChannelText{
		Channel: 0, TextType: mesh.TxtTypePlain, UnixSeconds: 1_800_000_000, Text: "hello",
	})
	if len(responses) != 1 || responses[0] != (companion.ErrorResponse{Code: companion.ErrBadState}) {
		t.Fatalf("dry send responses = %#v", responses)
	}
	refused := observed.FilterMessage("station frame refused").All()
	if len(refused) != 1 {
		t.Fatalf("dry send refusal logs = %#v", refused)
	}
	fields := refused[0].ContextMap()
	if fields["reason"] != "dry" || fields["kind"] != "station-channel-text" || fields["corr"] == "" {
		t.Fatalf("dry send refusal fields = %#v", fields)
	}
}

func TestAFloodedLoginIsAnsweredInsideThePathReturn(t *testing.T) {
	// A question this station flooded comes back as a path return: the
	// route home and the answer travel in one packet, the answer as
	// its extra. Reading only the route left the client waiting for a
	// reply that had already arrived, and its retry then succeeded
	// down the freshly learnt route — a login that worked on the
	// second attempt and never on the first.
	svc := testRFService(t)
	peer := testPeer(t, 23)
	addPeer(t, svc, peer, 0, nil)
	secret, err := peer.SharedSecret(svc.id.PubKey[:])
	if err != nil {
		t.Fatal(err)
	}
	svc.handle(t.Context(), companion.SendLogin{
		PublicKey: peer.PubKey, Password: "raccoon",
	})
	takeEmission(t, svc)

	app := attachApplication(t, svc)
	loginReply, err := mesh.FrameLoginReply(mesh.LoginReply{
		Clock: 0x11223344, Result: mesh.LoginOK, KeepAlive: 2,
		IsAdmin: true, Permissions: 0x05, FirmwareLevel: 13,
	})
	if err != nil {
		t.Fatal(err)
	}
	packet, err := mesh.BuildPathReturn(svc.id.PubKey[:mesh.PathHashSize],
		peer.PubKey[:mesh.PathHashSize], secret, 1, []byte{4},
		byte(mesh.PayloadTypeResponse), loginReply)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := packet.MarshalBinary()
	// The RX log and the path update reach the application first; the
	// answer is the one that matters and must not be among the ones
	// that never come.
	pushes := readPushesAfter(t, app, 3,
		func() { svc.processRF(t.Context(), radio.Frame{Payload: raw}) })
	want := append([]byte{byte(companion.PushLoginSuccess), 1}, peer.PubKey[:6]...)
	want = append(want, 0x44, 0x33, 0x22, 0x11, 0x05, 13)
	found := false
	for _, push := range pushes {
		if bytes.Equal(push, want) {
			found = true
		}
	}
	if !found {
		t.Fatalf("no login push among %d; got % X, want % X", len(pushes), pushes, want)
	}
	// The route the same packet taught must be kept too: the answer
	// must not cost the client the way home it came with.
	if c := svc.contacts[peer.PubKey].info; c.PathLen != 1 || c.Path[0] != 4 {
		t.Fatalf("stored path = %+v", c)
	}
}

// A frame a peer on our controller handed us never touched the
// demodulator, so its zero measurements must not become the station's
// last reading. It still earns its raw push: applications date a
// contact from that log, and withholding it froze the "last seen" of
// the relay sharing our antenna.
func TestHandedOverFrameKeepsItsPushButNotTheAirAccount(t *testing.T) {
	core, observed := observer.New(logging.TraceLevel)
	spec := testSpec(t)
	spec.Log = zap.New(core)
	spec.TX = station.TXPolicy{Mode: config.TXShadow, QueueDepth: 4}
	built, err := build(spec)
	if err != nil {
		t.Fatal(err)
	}
	svc := requireService(t, built)
	svc.rfDevice = &stationRadio{}
	svc.duty = radio.NewAirtimeLedger(time.Hour, nil)

	stationSide, appSide := net.Pipe()
	defer stationSide.Close()
	defer appSide.Close()
	svc.mu.Lock()
	svc.client, svc.generation = stationSide, 1
	svc.mu.Unlock()
	writerCtx, cancelWriter := context.WithCancel(t.Context())
	defer cancelWriter()
	go svc.runPushes(writerCtx)

	// A real reception first, to leave a reading worth protecting.
	advert, err := mesh.BuildAck([]byte{9, 9, 9, 9})
	if err != nil {
		t.Fatal(err)
	}
	heard, _ := advert.MarshalBinary()
	svc.processRF(t.Context(), radio.Frame{Payload: heard, SNR: 5.5, RSSI: -87, Airtime: time.Second})

	svc.mu.Lock()
	rssiAfterAir, snrAfterAir, airAfterAir := svc.stats.lastRSSIDBm, svc.stats.lastSNRx4, svc.stats.rxAir
	svc.mu.Unlock()
	if rssiAfterAir != -87 {
		t.Fatalf("last rssi after a real reception = %d, want -87", rssiAfterAir)
	}

	// Then the same shape arriving from the peer beside us.
	relayed, err := mesh.BuildAck([]byte{7, 7, 7, 7})
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := relayed.MarshalBinary()
	cause := correlation.New()
	svc.processRF(t.Context(), radio.Frame{
		Correlation: correlation.New(), CausedBy: cause,
		Payload: raw, Binding: "relay:mc", Airtime: time.Second,
	})

	svc.mu.Lock()
	rssi, snr, air := svc.stats.lastRSSIDBm, svc.stats.lastSNRx4, svc.stats.rxAir
	received := svc.stats.received
	svc.mu.Unlock()
	// Counted as a packet: StatsPackets counts frames, and
	// receivedFlood/receivedDirect count this one whatever we do here.
	if received != 2 {
		t.Fatalf("received = %d, want both frames counted", received)
	}
	if rssi != rssiAfterAir || snr != snrAfterAir {
		t.Fatalf("hand-over moved the last reading to rssi %d snr %d, want %d/%d",
			rssi, snr, rssiAfterAir, snrAfterAir)
	}
	if air != airAfterAir {
		t.Fatalf("hand-over spent %s of receive airtime, want %s", air, airAfterAir)
	}
	if got := observed.FilterMessage("station radio reception").Len(); got != 1 {
		t.Fatalf("radio reception logs = %d, want only the demodulated frame", got)
	}
	handed := observed.FilterMessage("station frame handed over").All()
	if len(handed) != 1 || handed[0].ContextMap()["binding"] != "relay:mc" ||
		handed[0].ContextMap()["caused_by"] != cause.Short() {
		t.Fatalf("station hand-over log = %+v", handed)
	}

	// Both frames reached the application as raw receptions: the one
	// off the air, and the one handed to us.
	for i, what := range []string{"the demodulated frame", "the handed-over frame"} {
		frame, err := companion.ReadFrame(appSide, companion.ToApplication)
		if err != nil {
			t.Fatalf("push %d (%s): %v", i+1, what, err)
		}
		if frame.Payload[0] != byte(companion.PushLogRXData) {
			t.Fatalf("push %d (%s) = % X, want a raw reception log", i+1, what, frame.Payload)
		}
	}
}

// The reference logs no packet over 173 bytes; the stream carries a
// long one whole, path included.
func TestLongReceptionReachesTheApplicationWhole(t *testing.T) {
	built, err := build(testSpec(t))
	if err != nil {
		t.Fatal(err)
	}
	svc := requireService(t, built)
	stationSide, appSide := net.Pipe()
	defer stationSide.Close()
	defer appSide.Close()
	svc.mu.Lock()
	svc.client, svc.generation = stationSide, 1
	svc.mu.Unlock()
	writerCtx, cancelWriter := context.WithCancel(t.Context())
	defer cancelWriter()
	go svc.runPushes(writerCtx)

	group, err := mesh.NewGroupChannel(bytes.Repeat([]byte{7}, 16))
	if err != nil {
		t.Fatal(err)
	}
	packet, err := mesh.BuildGroupDatagram(mesh.PayloadTypeGrpTxt, group,
		mesh.BuildGroupText(time.Unix(1_800_000_000, 0), "bob", string(bytes.Repeat([]byte{'x'}, 140))))
	if err != nil {
		t.Fatal(err)
	}
	packet.SetPathHashSizeAndCount(1, 30)
	packet.Path = bytes.Repeat([]byte{9}, 30)
	raw, _ := packet.MarshalBinary()
	if 3+len(raw) <= companion.MaxPayload {
		t.Fatalf("a %d-byte packet fits the reference's frame", len(raw))
	}
	svc.processRF(t.Context(), radio.Frame{Payload: raw, SNR: 2, RSSI: -100})
	if err := appSide.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	frame, err := companion.ReadFrame(appSide, companion.ToApplication)
	if err != nil || frame.Payload[0] != byte(companion.PushLogRXData) || !bytes.Equal(frame.Payload[3:], raw) {
		t.Fatalf("raw push = % X, %v", frame.Payload, err)
	}
}

// A CRC refusal is traffic, not a reception: it earns its place in
// the error tally and nowhere else. The reference gates logRxRaw on a
// payload it could read, and the measurement it would report belongs
// to the last frame a demodulator actually produced.
func TestCorruptReceptionCountsWithoutPushOrMeasurement(t *testing.T) {
	spec := testSpec(t)
	spec.TX = station.TXPolicy{Mode: config.TXShadow, QueueDepth: 4}
	built, err := build(spec)
	if err != nil {
		t.Fatal(err)
	}
	svc := requireService(t, built)
	svc.rfDevice = &stationRadio{}
	svc.duty = radio.NewAirtimeLedger(time.Hour, nil)

	stationSide, appSide := net.Pipe()
	defer stationSide.Close()
	defer appSide.Close()
	svc.mu.Lock()
	svc.client, svc.generation = stationSide, 1
	svc.mu.Unlock()
	writerCtx, cancelWriter := context.WithCancel(t.Context())
	defer cancelWriter()
	go svc.runPushes(writerCtx)

	// One real reception, to leave a measurement worth keeping.
	heard, err := mesh.BuildAck([]byte{1, 2, 3, 4})
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := heard.MarshalBinary()
	svc.processRF(t.Context(), radio.Frame{Payload: raw, SNR: 5.5, RSSI: -87})
	if frame, err := companion.ReadFrame(appSide, companion.ToApplication); err != nil ||
		frame.Payload[0] != byte(companion.PushLogRXData) {
		t.Fatalf("the demodulated frame owed a raw push: %v", err)
	}

	// Then a CRC refusal, as the driver reports one: no payload, no
	// measurement, no airtime.
	svc.recordCorruptReception(radio.Frame{})

	svc.mu.Lock()
	errs, rssi, snr := svc.stats.receiveErrors, svc.stats.lastRSSIDBm, svc.stats.lastSNRx4
	svc.mu.Unlock()
	if errs != 1 {
		t.Fatalf("receiveErrors = %d, want the refusal counted", errs)
	}
	if want := int8(mesh.EncodeSNR(5.5)); rssi != -87 || snr != want {
		t.Fatalf("last measurement = %d dBm / %d, want the demodulated frame's -87 / %d",
			rssi, snr, want)
	}
	if err := appSide.SetReadDeadline(time.Now().Add(150 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if extra, err := companion.ReadFrame(appSide, companion.ToApplication); err == nil {
		t.Fatalf("the CRC refusal pushed % X", extra.Payload)
	}
}
