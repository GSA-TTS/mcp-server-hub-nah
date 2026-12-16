package router

import (
	"context"
	"testing"

	"github.com/obot-platform/nah/pkg/tracing"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	kclient "sigs.k8s.io/controller-runtime/pkg/client"
)

type triggerStatusClient struct {
	kclient.Client
	writer kclient.SubResourceWriter
}

func (c *triggerStatusClient) Status() kclient.SubResourceWriter {
	return c.writer
}

type triggerStatusWriter struct {
	kclient.SubResourceWriter
	t      *testing.T
	queue  *triggers
	called bool
}

func (w *triggerStatusWriter) Update(ctx context.Context, obj kclient.Object, _ ...kclient.SubResourceUpdateOption) error {
	w.t.Helper()
	w.called = true
	pending := drainTriggerTestQueue(w.queue)
	if len(pending) != 1 {
		w.t.Fatal("handler must enqueue before status save")
	}
	// Model the status response decoding into the caller's supplied object.
	obj.SetLabels(map[string]string{"state": "saved"})
	obj.(*triggerPod).Status.Conditions[0].Status = corev1.ConditionFalse
	w.queue.process(ctx, pending)
	for _, snapshot := range pending {
		if snapshot == obj || snapshot.(*triggerPod).Status.Conditions[0].Status != corev1.ConditionTrue {
			w.t.Fatal("status response mutation must not alter the queued snapshot")
		}
	}
	return nil
}

func TestHandleTriggerSnapshotBeforeStatusSave(t *testing.T) {
	queue, recorder := newTriggerTestQueue()
	req := triggerTestRequest()
	writer := &triggerStatusWriter{t: t, queue: queue}
	trace := tracing.New("nah/router/test", "")
	hs := &HandlerSet{
		tracing:  trace,
		handlers: handlers{handlers: map[schema.GroupVersionKind][]handler{}, tracing: trace},
		save:     save{client: &triggerStatusClient{writer: writer}, tracing: trace},
	}
	// Share the actual handler's queue with the controlled status writer.
	hs.triggers.triggerLock = queue.triggerLock
	hs.triggers.triggerRunning = true
	hs.triggers.trigger = recorder
	hs.triggers.register(req.GVK, "test/target", req.GVK, objectMatcher{
		Selector: labels.SelectorFromSet(labels.Set{"state": "ready"}),
	})
	writer.queue = &hs.triggers
	hs.handlers.AddHandler("change status", req.GVK, HandlerFunc(func(req Request, _ Response) error {
		req.Object.(*triggerPod).Status.Phase = corev1.PodSucceeded
		return nil
	}))
	result, err := hs.handle(req.Ctx, req.GVK, req.Key, req.Object, false)
	if err != nil {
		t.Fatal(err)
	}
	if !writer.called || result.(*triggerPod).Status.Conditions[0].Status != corev1.ConditionFalse {
		t.Fatal("handler must save status and return the updated object")
	}
	if len(recorder.keys) != 1 || recorder.keys[0] != "test/target" {
		t.Fatalf("matching must use pre-save labels: %v", recorder.keys)
	}
}
