package kube

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"
	utilexec "k8s.io/client-go/util/exec"
)

// ExecResult is the outcome of a command run in a container.
type ExecResult struct {
	Stdout, Stderr string
	ExitCode       int
}

// Executor runs commands in pod containers on one cluster. Build it once per cluster.
type Executor struct {
	cfg  *rest.Config
	core rest.Interface
}

// NewExecutor builds the exec client for one cluster.
func NewExecutor(cfg *rest.Config) (*Executor, error) {
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("exec client: %w", err)
	}
	return &Executor{cfg: cfg, core: cs.CoreV1().RESTClient()}, nil
}

// Exec runs cmd in a container of a pod and returns its output and exit code.
// A command that exits with a code is a result, not an error.
func (x *Executor) Exec(
	ctx context.Context,
	ns, pod, container string,
	cmd []string,
) (ExecResult, error) {
	req := x.core.Post().
		Resource("pods").Namespace(ns).Name(pod).SubResource("exec").
		VersionedParams(&corev1.PodExecOptions{
			Container: container,
			Command:   cmd,
			Stdout:    true,
			Stderr:    true,
		}, scheme.ParameterCodec)
	exec, err := remotecommand.NewSPDYExecutor(x.cfg, "POST", req.URL())
	if err != nil {
		return ExecResult{}, fmt.Errorf("exec %s/%s: %w", ns, pod, err)
	}
	var stdout, stderr bytes.Buffer
	err = exec.StreamWithContext(ctx, remotecommand.StreamOptions{Stdout: &stdout, Stderr: &stderr})
	res := ExecResult{Stdout: stdout.String(), Stderr: stderr.String()}
	var exitErr utilexec.ExitError
	if errors.As(err, &exitErr) {
		res.ExitCode = exitErr.ExitStatus()
		return res, nil
	}
	if err != nil {
		return res, fmt.Errorf("exec %s/%s: %w", ns, pod, err)
	}
	return res, nil
}
