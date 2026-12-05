// Package supervisor runs sandboxed workers on one host for the session
// runtime (package sandbox is the client). Each worker is a Firecracker
// microVM.
//
// A client opens one HTTP/2 stream over mTLS for each worker, and names the
// session and its bindings first. The supervisor opens the session's tree
// with Config.Workspace, then boots a VM: Firecracker in new user, pid,
// mount, network, IPC, UTS and cgroup namespaces, with the guest kernel,
// the read-only root file system image, no network device, and a vsock
// device. The guest's init, the worker (sandbox/worker), mounts
// /workspace over 9P2000.L on one vsock connection, which the supervisor
// serves from the tree itself, and sends ready on another. Then the
// supervisor relays control frames between the stream and the guest: only
// a run's output and its done reach the client, and no credential reaches
// the VM. Each run carries the bindings of its call: when they differ from
// the tree's, the supervisor opens the tree again with them, and the run
// and every later 9P request see the new tree.
//
// The guest is not trusted. The supervisor reads at most wire.MaxBody per
// frame from it, accepts only ready (once, first), and the output and done
// of a run the client started, and sends on only the fields of those
// messages. If the guest sends anything else, the supervisor kills the VM.
// A 9P request reaches only the session's tree, through vfs.Files.
//
// A worker lives as long as its stream. When the stream ends, the
// supervisor kills the VM. A guest that closes its control connection has
// the stop timeout to power off before the supervisor kills the VM. When
// the VM ends, the supervisor sends Firecracker's exit on the stream and
// ends the stream.
package supervisor

import (
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"reflect"
	"sync"
	"time"

	"github.com/hugelgupf/p9/p9"

	"github.com/ryanaldo34/tacklr/sandbox/internal/wire"
	"github.com/ryanaldo34/tacklr/vfs"
)

const (
	defaultStopTimeout = 5 * time.Second
	defaultBootTimeout = 10 * time.Second
	defaultVCPUs       = 1
	defaultMemoryMiB   = 512
	readHeaderTimeout  = 10 * time.Second
)

// Config configures a Supervisor.
type Config struct {
	// Firecracker is the absolute path of the firecracker binary. The
	// supervisor's user must be able to open /dev/kvm.
	Firecracker string
	// Kernel is the absolute path of the guest kernel (make sandbox-image):
	// it has 9P and vsock built in.
	Kernel string
	// Rootfs is the absolute path of the guest's root file system image
	// (make sandbox-image): ext4 with the worker as its init. Every VM
	// opens it read-only.
	Rootfs string
	// VCPUs is the vCPU count of each VM. Zero is 1.
	VCPUs int
	// MemoryMiB is the memory of each VM. Zero is 512.
	MemoryMiB int
	// Log, if set, gets Firecracker's log and each guest's console.
	Log io.Writer
	// TLS is the server's TLS configuration. It must have the server
	// certificate (Certificates or GetCertificate) and ClientCAs, the roots
	// that verify client certificates. The supervisor sets TLS 1.3 as the
	// minimum version and requires a verified client certificate.
	// GetConfigForClient is refused, because it could replace those
	// settings.
	TLS *tls.Config
	// Authorize, if set, decides if a verified client may start a worker.
	// It gets the client's leaf certificate. An error gets 403 Forbidden.
	// If it is nil, every client that ClientCAs verifies may start workers.
	Authorize func(client *x509.Certificate) error
	// Workspace opens a session's tree for its workers: the host's tree, as
	// its session runtime builds it, with the bindings the client sends at
	// open and with each run. The supervisor serves the guest's /workspace
	// from it; the guest never holds a credential. A host that refreshes a
	// token itself builds the binding's holder with that refresh
	// (vfs.NewTokenHolder). Nil is an empty tree.
	Workspace vfs.OpenVFS
	// BootTimeout is the time a VM has to boot and connect. After it, the
	// supervisor kills the VM. Zero is 10 seconds.
	BootTimeout time.Duration
	// StopTimeout is the time a guest that closed its control connection
	// has to power off. After it, the supervisor kills the VM. Zero is 5
	// seconds.
	StopTimeout time.Duration
}

// Supervisor starts and watches the workers of one host.
type Supervisor struct {
	config  Config
	machine machine
	tls     *tls.Config
}

// New checks config and returns a Supervisor.
func New(config Config) (*Supervisor, error) {
	switch {
	case !filepath.IsAbs(config.Firecracker):
		return nil, errors.New("supervisor: Firecracker must be an absolute path")
	case !filepath.IsAbs(config.Kernel):
		return nil, errors.New("supervisor: Kernel must be an absolute path")
	case !filepath.IsAbs(config.Rootfs):
		return nil, errors.New("supervisor: Rootfs must be an absolute path")
	case config.TLS == nil:
		return nil, errors.New("supervisor: TLS is required")
	case config.TLS.ClientCAs == nil:
		return nil, errors.New("supervisor: TLS.ClientCAs is required to verify clients")
	case config.TLS.GetConfigForClient != nil:
		return nil, errors.New("supervisor: TLS.GetConfigForClient is not supported")
	}
	m := machine{
		firecracker: config.Firecracker,
		kernel:      config.Kernel,
		rootfs:      config.Rootfs,
		vcpus:       cmp.Or(config.VCPUs, defaultVCPUs),
		memoryMiB:   cmp.Or(config.MemoryMiB, defaultMemoryMiB),
		log:         config.Log,
	}
	config.StopTimeout = cmp.Or(config.StopTimeout, defaultStopTimeout)
	config.BootTimeout = cmp.Or(config.BootTimeout, defaultBootTimeout)
	if config.Workspace == nil {
		config.Workspace = vfs.Tree()
	}
	serverTLS := config.TLS.Clone()
	serverTLS.MinVersion = tls.VersionTLS13
	serverTLS.ClientAuth = tls.RequireAndVerifyClientCert
	return &Supervisor{config: config, machine: m, tls: serverTLS}, nil
}

// Serve accepts mTLS connections on listener until ctx ends. When ctx
// ends, Serve kills every worker, waits until each stream has ended, and
// returns nil.
func (s *Supervisor) Serve(ctx context.Context, listener net.Listener) error {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+wire.StreamPath, s.serveWorker)
	protocols := new(http.Protocols)
	protocols.SetHTTP2(true)
	server := &http.Server{
		Handler:           mux,
		TLSConfig:         s.tls,
		Protocols:         protocols,
		ReadHeaderTimeout: readHeaderTimeout,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	shutdown := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		_ = server.Shutdown(context.WithoutCancel(ctx))
		close(shutdown)
	})
	err := server.ServeTLS(listener, "", "")
	if stop() {
		return err
	}
	<-shutdown
	return nil
}

func (s *Supervisor) serveWorker(w http.ResponseWriter, r *http.Request) {
	if s.config.Authorize != nil {
		if err := s.config.Authorize(r.TLS.PeerCertificates[0]); err != nil {
			http.Error(w, err.Error(), http.StatusForbidden)
			return
		}
	}
	open, err := wire.Read(r.Body)
	if err != nil || open.Message.Type != wire.TypeOpen {
		http.Error(w, "the stream must start with open", http.StatusBadRequest)
		return
	}
	w.WriteHeader(http.StatusOK)
	stream := http.NewResponseController(w)
	_ = stream.Flush()
	var sends sync.Mutex
	send := func(f wire.Frame) {
		sends.Lock()
		defer sends.Unlock()
		if writeFrame(w, f) == nil {
			_ = stream.Flush()
		}
	}
	refuse := func(status int, message string) {
		send(wire.Frame{Kind: wire.KindControl, Message: wire.Message{Type: wire.TypeRefused, Code: &status, Error: message}})
	}
	ms, err := s.config.Workspace(r.Context(), open.Message.Session, vfs.Request{Bindings: open.Message.Bindings})
	if err != nil {
		refuse(http.StatusBadGateway, "the workspace could not open: "+err.Error())
		return
	}
	p, err := startProcess(s.machine)
	if err != nil {
		refuse(http.StatusInternalServerError, "the worker could not start")
		return
	}
	defer p.close()
	ws := newWorkspace(r.Context(), vfs.NewFiles(ms))
	served := make(chan struct{})
	go func() {
		defer close(served)
		if conn, err := p.accept(p.workspace, s.config.BootTimeout); err == nil {
			_ = p9.NewServer(ws).Handle(conn, conn)
		}
	}()
	defer func() {
		p.kill()
		<-served
	}()
	if p.conn, err = p.accept(p.control, s.config.BootTimeout); err != nil {
		p.kill()
		<-p.exited
		send(wire.Frame{Kind: wire.KindControl, Message: wire.Message{Type: wire.TypeExit, Exit: p.exit()}})
		return
	}
	s.relay(r, send, p, ws, open.Message)
}

// relay moves frames between the client's stream r and the guest until
// one of them ends. Before it sends a run on whose bindings differ from
// the tree's, it opens the tree again with them and serves ws from it; if
// the tree cannot open, the run is done with that error.
func (s *Supervisor) relay(r *http.Request, send func(wire.Frame), p *process, ws *workspace, open wire.Message) {
	done := make(chan struct{})
	defer close(done)
	client := receive(r.Body, done)
	worker := receive(p.conn, done)
	bindings := open.Bindings
	var stopTimeout <-chan time.Time
	var stream protocol
	for {
		select {
		case c := <-client:
			forward, valid := stream.fromClient(c.frame)
			if c.err != nil || !valid {
				return
			}
			if m := c.frame.Message; !reflect.DeepEqual(m.Bindings, bindings) {
				ms, err := s.config.Workspace(r.Context(), open.Session, vfs.Request{Bindings: m.Bindings})
				if err != nil {
					stream.runs--
					code := -1
					send(wire.Frame{Kind: wire.KindControl, Message: wire.Message{Type: wire.TypeDone, ID: m.ID, Code: &code, Error: "the workspace could not open: " + err.Error()}})
					continue
				}
				bindings = m.Bindings
				ws.serve(vfs.NewFiles(ms))
			}
			_ = writeFrame(p.conn, forward)
		case g := <-worker:
			if errors.Is(g.err, io.EOF) {
				worker = nil
				stopTimeout = time.After(s.config.StopTimeout)
				continue
			}
			forward, valid := stream.fromWorker(g.frame)
			if g.err != nil || !valid {
				p.kill()
				worker = nil
				continue
			}
			send(forward)
		case <-stopTimeout:
			p.kill()
		case <-p.exited:
			send(wire.Frame{Kind: wire.KindControl, Message: wire.Message{Type: wire.TypeExit, Exit: p.exit()}})
			return
		case <-r.Context().Done():
			return
		}
	}
}

// protocol is what each side of one worker's stream may send now. The
// client sends runs. The guest sends ready once and first, then the output
// and done of the runs the client started. Each frame it lets through
// carries only the fields of its type.
type protocol struct {
	ready bool
	runs  int
}

// fromClient returns the frame to send to the guest for a frame from the
// client, and false if the client may not send f.
func (p *protocol) fromClient(f wire.Frame) (wire.Frame, bool) {
	m := f.Message
	if m.Type != wire.TypeRun || m.ID == 0 {
		return wire.Frame{}, false
	}
	p.runs++
	return control(wire.Message{Type: wire.TypeRun, ID: m.ID, Script: m.Script})
}

// fromWorker returns the frame to send to the client for a frame from the
// guest, and false if the guest may not send f now.
func (p *protocol) fromWorker(f wire.Frame) (wire.Frame, bool) {
	m := f.Message
	switch {
	case f.Kind != wire.KindControl && p.ready && p.runs > 0:
		return f, true
	case m.Type == wire.TypeReady && !p.ready:
		p.ready = true
		return control(wire.Message{Type: wire.TypeReady})
	case m.Type == wire.TypeDone && p.ready && p.runs > 0 && m.ID != 0 && m.Code != nil:
		p.runs--
		return control(wire.Message{Type: wire.TypeDone, ID: m.ID, Code: m.Code, Error: m.Error})
	}
	return wire.Frame{}, false
}

// control is m as a frame the protocol lets through.
func control(m wire.Message) (wire.Frame, bool) {
	return wire.Frame{Kind: wire.KindControl, Message: m}, true
}

// writeFrame writes f as its kind.
func writeFrame(w io.Writer, f wire.Frame) error {
	if f.Kind == wire.KindControl {
		return wire.Write(w, f.Message)
	}
	return wire.WriteData(w, f.Kind, f.Data)
}

// received is one result of a read: a frame, or the error that ended the
// reads.
type received struct {
	frame wire.Frame
	err   error
}

// receive reads frames from r and sends each result on the channel. It
// stops after the first error, or when done closes.
func receive(r io.Reader, done <-chan struct{}) <-chan received {
	results := make(chan received)
	go func() {
		for {
			f, err := wire.Read(r)
			select {
			case results <- received{frame: f, err: err}:
			case <-done:
				return
			}
			if err != nil {
				return
			}
		}
	}()
	return results
}
