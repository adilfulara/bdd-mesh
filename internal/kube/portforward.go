package kube

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/httpstream"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/portforward"
	"k8s.io/client-go/transport/spdy"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	maxDialTimeout   = 5 * time.Second
	closeWaitTimeout = 5 * time.Second
	maxErrOutBytes   = 8 * 1024
)

// PortForwardTarget is a Ready pod and the container port that backs a Service port.
type PortForwardTarget struct {
	Namespace  string
	Pod        string
	TargetPort int32
}

// ResolveServiceTarget finds one Ready TCP pod behind Service ns/name and resolves the TCP
// container port backing servicePort. It supports numeric targetPort, named targetPort matched
// against the pod's TCP container ports, and an unset targetPort (which defaults to servicePort).
func ResolveServiceTarget(
	ctx context.Context,
	c client.Client,
	ns, name string,
	servicePort int32,
) (PortForwardTarget, error) {
	var svc corev1.Service
	if err := c.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, &svc); err != nil {
		return PortForwardTarget{}, fmt.Errorf("get service %s/%s: %w", ns, name, err)
	}
	if len(svc.Spec.Selector) == 0 {
		return PortForwardTarget{}, fmt.Errorf("service %s/%s has no selector", ns, name)
	}
	portIdx := slices.IndexFunc(svc.Spec.Ports, func(p corev1.ServicePort) bool {
		return p.Port == servicePort && isTCP(p.Protocol)
	})
	if portIdx < 0 {
		return PortForwardTarget{}, fmt.Errorf(
			"service %s/%s has no TCP port %d",
			ns,
			name,
			servicePort,
		)
	}
	svcPort := svc.Spec.Ports[portIdx]

	pods, err := ListPods(ctx, c, ns, svc.Spec.Selector)
	if err != nil {
		return PortForwardTarget{}, fmt.Errorf("list pods for service %s/%s: %w", ns, name, err)
	}
	slices.SortFunc(pods, func(a, b corev1.Pod) int { return strings.Compare(a.Name, b.Name) })
	var pod *corev1.Pod
	for i := range pods {
		p := &pods[i]
		if p.DeletionTimestamp == nil && p.Status.Phase == corev1.PodRunning &&
			podHasReadyCondition(p) {
			pod = p
			break
		}
	}
	if pod == nil {
		return PortForwardTarget{}, fmt.Errorf("no ready pod for service %s/%s", ns, name)
	}
	targetPort, err := resolveTargetPort(*pod, svcPort)
	if err != nil {
		return PortForwardTarget{}, fmt.Errorf(
			"service %s/%s port %d: %w",
			ns,
			name,
			servicePort,
			err,
		)
	}
	return PortForwardTarget{
		Namespace:  pod.Namespace,
		Pod:        pod.Name,
		TargetPort: targetPort,
	}, nil
}

func isTCP(p corev1.Protocol) bool {
	return p == "" || p == corev1.ProtocolTCP
}

func resolveTargetPort(pod corev1.Pod, svcPort corev1.ServicePort) (int32, error) {
	switch svcPort.TargetPort.Type {
	case intstr.Int:
		if svcPort.TargetPort.IntVal > 0 {
			return svcPort.TargetPort.IntVal, nil
		}
		return svcPort.Port, nil
	case intstr.String:
		name := svcPort.TargetPort.StrVal
		if name == "" {
			return svcPort.Port, nil
		}
		for _, c := range pod.Spec.Containers {
			for _, cp := range c.Ports {
				if cp.Name == name && cp.ContainerPort > 0 && isTCP(cp.Protocol) {
					return cp.ContainerPort, nil
				}
			}
		}
		return 0, fmt.Errorf(
			"pod %s/%s has no TCP container port named %q",
			pod.Namespace,
			pod.Name,
			name,
		)
	default:
		return 0, fmt.Errorf("unsupported targetPort type %v", svcPort.TargetPort.Type)
	}
}

// cappedBuffer is a concurrency-safe byte buffer capped at max bytes.
type cappedBuffer struct {
	mu  sync.Mutex
	max int
	buf bytes.Buffer
}

func (b *cappedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if rem := b.max - b.buf.Len(); rem > 0 {
		if len(p) > rem {
			b.buf.Write(p[:rem])
		} else {
			b.buf.Write(p)
		}
	}
	return len(p), nil
}

func (b *cappedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// PortForward is a live local TCP tunnel to a pod port.
type PortForward struct {
	addr      string
	stopOnce  sync.Once
	stopCh    chan struct{}
	done      chan struct{}
	stopAfter func() bool
	closeWait time.Duration // zero means closeWaitTimeout (5s)
}

// Address returns the local "127.0.0.1:<port>" address of the tunnel.
func (p *PortForward) Address() string { return p.addr }

// Stop closes the tunnel. It is safe to call more than once.
func (p *PortForward) Stop() {
	p.stopOnce.Do(func() { close(p.stopCh) })
}

// Close stops the tunnel and waits up to closeWaitTimeout for ForwardPorts to return.
func (p *PortForward) Close() {
	if p.stopAfter != nil {
		p.stopAfter()
	}
	p.Stop()
	wait := p.closeWait
	if wait <= 0 {
		wait = closeWaitTimeout
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-p.done:
	case <-timer.C:
	}
}

// boundedDialConfig clones cfg and bounds Timeout to the remaining time in ctx, at most 5s.
func boundedDialConfig(ctx context.Context, cfg *rest.Config) *rest.Config {
	out := rest.CopyConfig(cfg)
	timeout := maxDialTimeout
	if deadline, ok := ctx.Deadline(); ok {
		if rem := time.Until(deadline); rem < timeout {
			timeout = max(rem, time.Millisecond)
		}
	}
	if out.Timeout > 0 && out.Timeout < timeout {
		timeout = out.Timeout
	}
	out.Timeout = timeout
	return out
}

// StartPortForward opens a local port-forward tunnel on 127.0.0.1 to target through the API
// server, preferring WebSocket tunneling and falling back to SPDY. The tunnel stops when ctx
// ends or Close is called. Callers must call Close when done.
func StartPortForward(
	ctx context.Context,
	cfg *rest.Config,
	target PortForwardTarget,
) (*PortForward, error) {
	dialCfg := boundedDialConfig(ctx, cfg)
	cs, err := kubernetes.NewForConfig(dialCfg)
	if err != nil {
		return nil, fmt.Errorf("port-forward to %s/%s: %w", target.Namespace, target.Pod, err)
	}
	reqURL := cs.CoreV1().RESTClient().Post().
		Resource("pods").
		Namespace(target.Namespace).
		Name(target.Pod).
		SubResource("portforward").
		URL()

	transport, upgrader, err := spdy.RoundTripperFor(dialCfg)
	if err != nil {
		return nil, fmt.Errorf(
			"port-forward to %s/%s: spdy transport: %w",
			target.Namespace,
			target.Pod,
			err,
		)
	}
	spdyDialer := spdy.NewDialer(
		upgrader,
		&http.Client{Transport: transport, Timeout: dialCfg.Timeout},
		http.MethodPost,
		reqURL,
	)
	wsDialer, err := portforward.NewSPDYOverWebsocketDialer(reqURL, dialCfg)
	if err != nil {
		return nil, fmt.Errorf(
			"port-forward to %s/%s: websocket dialer: %w",
			target.Namespace,
			target.Pod,
			err,
		)
	}
	dialer := portforward.NewFallbackDialer(wsDialer, spdyDialer, func(err error) bool {
		return httpstream.IsUpgradeFailure(err) || httpstream.IsHTTPSProxyError(err)
	})

	stopCh := make(chan struct{})
	readyCh := make(chan struct{})
	errOut := &cappedBuffer{max: maxErrOutBytes}
	fw, err := portforward.NewOnAddresses(
		dialer,
		[]string{"127.0.0.1"},
		[]string{fmt.Sprintf("0:%d", target.TargetPort)},
		stopCh,
		readyCh,
		io.Discard,
		errOut,
	)
	if err != nil {
		return nil, fmt.Errorf("port-forward to %s/%s: %w", target.Namespace, target.Pod, err)
	}

	pf := &PortForward{
		stopCh: stopCh,
		done:   make(chan struct{}),
	}
	pf.stopAfter = context.AfterFunc(ctx, pf.Stop)
	errCh := make(chan error, 1)
	go func() {
		defer close(pf.done)
		errCh <- fw.ForwardPorts()
	}()

	if err := waitPortForwardReady(ctx, target, readyCh, errCh, errOut, pf); err != nil {
		return nil, err
	}

	ports, err := fw.GetPorts()
	if err != nil {
		pf.Close()
		return nil, fmt.Errorf(
			"port-forward to %s/%s: get local port: %w",
			target.Namespace,
			target.Pod,
			err,
		)
	}
	if len(ports) == 0 {
		pf.Close()
		return nil, fmt.Errorf(
			"port-forward to %s/%s: no forwarded ports",
			target.Namespace,
			target.Pod,
		)
	}
	pf.addr = fmt.Sprintf("127.0.0.1:%d", ports[0].Local)
	return pf, nil
}

func waitPortForwardReady(
	ctx context.Context,
	target PortForwardTarget,
	readyCh <-chan struct{},
	errCh <-chan error,
	errOut *cappedBuffer,
	pf *PortForward,
) error {
	select {
	case <-readyCh:
		return nil
	case err := <-errCh:
		pf.Close()
		if ctx.Err() != nil {
			return fmt.Errorf(
				"port-forward to %s/%s: %w",
				target.Namespace,
				target.Pod,
				ctx.Err(),
			)
		}
		if err == nil {
			err = errors.New("stopped before ready")
		}
		if msg := strings.TrimSpace(errOut.String()); msg != "" {
			return fmt.Errorf(
				"port-forward to %s/%s: %w: %s",
				target.Namespace,
				target.Pod,
				err,
				msg,
			)
		}
		return fmt.Errorf("port-forward to %s/%s: %w", target.Namespace, target.Pod, err)
	case <-ctx.Done():
		pf.Close()
		return fmt.Errorf("port-forward to %s/%s: %w", target.Namespace, target.Pod, ctx.Err())
	}
}
