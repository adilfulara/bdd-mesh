package kube

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Upsert creates desired. When the object exists it reads it into existing, applies merge
// and updates it. The caller passes an empty existing of the same type.
func Upsert[T client.Object](
	ctx context.Context,
	log *slog.Logger,
	c client.Client,
	desired, existing T,
	merge func(existing, desired T),
) error {
	log = orDiscard(log)
	want := desired.DeepCopyObject().(T) // Create fills in fields on desired
	err := c.Create(ctx, desired)
	if err == nil {
		logApplied(ctx, log, "created", want)
		return nil
	}
	if !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create %s: %w", client.ObjectKeyFromObject(want), err)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(want), existing); err != nil {
		return fmt.Errorf("get %s: %w", client.ObjectKeyFromObject(want), err)
	}
	merge(existing, want)
	if err := c.Update(ctx, existing); err != nil {
		return fmt.Errorf("update %s: %w", client.ObjectKeyFromObject(want), err)
	}
	logApplied(ctx, log, "updated", want)
	return nil
}

// logApplied logs one object that Upsert wrote, at DEBUG.
func logApplied(ctx context.Context, log *slog.Logger, status string, obj client.Object) {
	log.DebugContext(ctx, "applied object",
		"kind", strings.TrimPrefix(fmt.Sprintf("%T", obj), "*"),
		"namespace", obj.GetNamespace(),
		"name", obj.GetName(),
		"status", status)
}

// CreateNamespace creates the namespace. A namespace that already exists is fine.
func CreateNamespace(
	ctx context.Context,
	log *slog.Logger,
	c client.Client,
	ns *corev1.Namespace,
) error {
	status := "created"
	if err := c.Create(ctx, ns); apierrors.IsAlreadyExists(err) {
		status = "exists"
	} else if err != nil {
		return fmt.Errorf("create namespace %s: %w", ns.Name, err)
	}
	orDiscard(log).DebugContext(ctx, "applied namespace", "namespace", ns.Name, "status", status)
	return nil
}

// UpsertRetrying is Upsert, tried again while the update hits a conflict. It writes a copy
// of desired each time, so desired stays unchanged.
func UpsertRetrying[T client.Object](
	ctx context.Context,
	log *slog.Logger,
	c client.Client,
	desired, existing T,
	merge func(existing, desired T),
) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		return Upsert(ctx, log, c, desired.DeepCopyObject().(T), existing, merge)
	})
}

// DeleteIfExists deletes obj. An object that is already gone counts as deleted.
func DeleteIfExists(ctx context.Context, c client.Client, obj client.Object) error {
	if err := c.Delete(ctx, obj); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return nil
}

// DeleteNamespace asks the cluster to delete the namespace. A namespace that is already gone
// counts as deleted. It does not wait for the namespace to finish terminating.
func DeleteNamespace(ctx context.Context, c client.Client, name string) error {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}
	if err := DeleteIfExists(ctx, c, ns); err != nil {
		return fmt.Errorf("delete namespace %s: %w", name, err)
	}
	return nil
}
