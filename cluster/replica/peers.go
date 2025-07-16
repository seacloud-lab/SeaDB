package replica

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/seafileltd/dtable-db/cluster/replica/raftproto"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/option"

	"github.com/dgraph-io/ristretto/z"
	log "github.com/sirupsen/logrus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const (
	HeartbeatInterval = 500 * time.Millisecond
)

var (
	ErrNoConnection        = errors.New("no connection exists")
	ErrUnhealthyConnection = errors.New("unhealthy connection")
	peerManager            *PeerManager
)

type PeerManager struct {
	peers      map[string]*Peer
	peersMutex sync.RWMutex
	gcCloser   *z.Closer
}

func initPeerManager() {
	peerManager = &PeerManager{
		peers:      make(map[string]*Peer),
		peersMutex: sync.RWMutex{},
		gcCloser:   z.NewCloser(1),
	}
	go peerManager.backgroundGC()
}

func shutdownPeerManager() {
	peerManager.gcCloser.SignalAndWait()

	peerManager.peersMutex.Lock()
	defer peerManager.peersMutex.Unlock()
	for _, peer := range peerManager.peers {
		err := peer.release()
		if err != nil {
			log.Errorf("release peer error: %v", err)
		}
	}
}

func (pm *PeerManager) getPeer(addr string) (*Peer, error) {
	pm.peersMutex.RLock()
	defer pm.peersMutex.RUnlock()

	peer, ok := pm.peers[addr]
	if !ok {
		return nil, ErrNoConnection
	}

	if !peer.isHealthy() {
		return nil, ErrUnhealthyConnection
	}

	return peer, nil
}

func (pm *PeerManager) getPeerExist(address string) (*Peer, bool) {
	pm.peersMutex.RLock()
	defer pm.peersMutex.RUnlock()

	p, ok := pm.peers[address]
	return p, ok
}

// connectPeer connects to a new peer.
func (pm *PeerManager) connectPeer(address string) (*Peer, error) {
	// it's already here.
	if p, ok := pm.getPeerExist(address); ok {
		return p, nil
	}

	peer, err := newPeer(address)
	if err != nil {
		return nil, err
	}

	pm.peersMutex.Lock()
	defer pm.peersMutex.Unlock()
	if p, ok := pm.peers[address]; ok {
		// other goroutine has created a peer, release the useless one.
		_ = peer.release()
		return p, nil
	}
	pm.peers[address] = peer

	return peer, nil
}

func (pm *PeerManager) backgroundGC() {
	defer pm.gcCloser.Done()

	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-pm.gcCloser.HasBeenClosed():
			return
		case <-ticker.C:
			if raftNode == nil {
				continue
			}

			needDelPeers := make([]*Peer, 0)
			referPeers := make(map[string]struct{})

			for _, addr := range raftNode.peers {
				referPeers[addr] = struct{}{}
			}

			pm.peersMutex.Lock()
			for addr, peer := range pm.peers {
				if _, ok := referPeers[addr]; ok {
					continue
				}
				// not referred by any group, release it.
				needDelPeers = append(needDelPeers, peer)
				delete(pm.peers, addr)
			}
			pm.peersMutex.Unlock()

			for _, delPeer := range needDelPeers {
				err := delPeer.release()
				if err != nil {
					log.Errorf("release peer error: %v", err)
				}
			}
		}
	}
}

// create a peer, and start health check.
func newPeer(addr string) (*Peer, error) {

	var connOpts []grpc.DialOption
	if option.RPC.EnableTLS {
		connOpts = append(connOpts, grpc.WithTransportCredentials(option.Others.ClientCred))
	} else {
		connOpts = append(connOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}

	conn, err := grpc.NewClient(addr, connOpts...)
	if err != nil {
		// we don't return directly, health check goroutine will try to reconnect.
		log.Errorf("unable to connect with: %s, err: %s", addr, err)
	}

	peer := &Peer{
		conn:     conn,
		Addr:     addr,
		lastHB:   time.Now(),
		dialOpts: connOpts,
		closer:   z.NewCloser(1),
		hbCloser: z.NewCloser(1),
	}
	go peer.healthCheck()
	return peer, nil
}

type Peer struct {
	sync.RWMutex

	// A Peer consists of one connection. gRPC uses HTTP2 transport to combine
	// messages in the same TCP stream.
	conn     *grpc.ClientConn
	dialOpts []grpc.DialOption
	Addr     string

	// last time received heartbeat from this Peer.
	lastHB time.Time

	closer *z.Closer
	// notify heartbeat goroutine exit.
	hbCloser *z.Closer
}

func (p *Peer) getConn() *grpc.ClientConn {

	p.RLock()

	defer p.RUnlock()

	return p.conn
}

// isHealthy returns whether the pool is healthy.
func (p *Peer) isHealthy() bool {
	if p == nil {
		return false
	}

	p.RLock()
	defer p.RUnlock()

	return time.Since(p.lastHB) < 4*HeartbeatInterval
}

func (p *Peer) setUnhealthy() {
	p.Lock()
	defer p.Unlock()

	p.lastHB = time.Time{}
}

func (p *Peer) release() error {
	p.closer.SignalAndWait()
	err := p.conn.Close()
	if err != nil {
		return fmt.Errorf("error while close peer %s connection: %w", p.Addr, err)
	}
	return nil
}

// Try to reconnect until success.
func (p *Peer) reconnect() error {
	for {
		select {
		case <-p.closer.HasBeenClosed():
			return p.closer.Ctx().Err()
		default:
			time.Sleep(time.Second)
			conn, err := grpc.NewClient(p.Addr, p.dialOpts...)
			if err == nil {
				// Make a ping to test out the connection.
				client := raftproto.NewRaftClient(conn)
				_, err = client.Ping(p.closer.Ctx(), &raftproto.Data{})
			}
			if err == nil {
				// we close last connection.
				if err := p.conn.Close(); err != nil {
					log.Errorf("error while closing connection: %v", err)
				}
				p.Lock()
				p.conn = conn
				// Reset lastHB timestamp after reconnect.
				// Otherwise, the healthCheck goroutine will trigger reconnect again
				// when the last HB timestamp is over 30 seconds ago.
				p.lastHB = time.Now()
				p.Unlock()
				log.Infof("reconnect with %s success", p.Addr)
				return nil
			}
			// we just log but not return, it will retry.
			log.Errorf("unable to reconnect with %s: %v", p.Addr, err)

			if conn != nil {
				if err := conn.Close(); err != nil {
					log.Errorf("error while closing connection: %v", err)
				}
			}
		}
	}

}

// updateHeartBeat running in a specific goroutine update peer heartbeat.
// If there are any network errors, it will return.
// So after successful reconnect, we should restart updateHeartBeat.
func (p *Peer) updateHeartBeat(errCh chan struct{}) {
	defer p.hbCloser.Done()

	cnn := p.getConn()
	client := raftproto.NewRaftClient(cnn)
	stream, err := client.Heartbeat(p.hbCloser.Ctx(), &raftproto.Data{})
	if err != nil {
		errCh <- struct{}{}
		return
	}

	for {
		select {
		case <-p.hbCloser.HasBeenClosed():
			return
		default:
			_, err := stream.Recv()
			if err != nil {
				if status.Code(err) == codes.Canceled {
					return
				}
				errCh <- struct{}{}
				log.Errorf("receive heartbeat error from %s: %v", p.Addr, err)
				return
			}
			p.Lock()
			p.lastHB = time.Now()
			p.Unlock()
		}
	}
}

func (p *Peer) healthCheck() {
	defer p.closer.Done()
	defer p.hbCloser.SignalAndWait()

	// Listen heartbeat error, we start reconnect after receive a signal.
	// It should be buffered otherwise it may block the updateHB goroutine exited.
	errCh := make(chan struct{}, 1)
	go p.updateHeartBeat(errCh)

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	reconnect := func() {
		log.Infof("trying to reconnect peer: %s", p.Addr)
		// notify last hb goroutine exit.
		p.hbCloser.SignalAndWait()
		err := p.reconnect()
		if err != nil {
			return
		}
		p.hbCloser = z.NewCloser(1)
		errCh = make(chan struct{}, 1)
		go p.updateHeartBeat(errCh)
	}

	for {
		select {
		case <-ticker.C:
			p.RLock()
			lastHb := p.lastHB
			p.RUnlock()
			if time.Since(lastHb) > 30*time.Second {
				log.Warnf("haven't received a heartbeat message from %s for too long", p.Addr)
				reconnect()
			}
		case <-errCh:
			reconnect()
		case <-p.closer.HasBeenClosed():
			return
		}
	}
}
