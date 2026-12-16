package router

import (
	"context"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	kclient "sigs.k8s.io/controller-runtime/pkg/client"
)

// Preserve the optional fields.Fields interface when copying a custom object.
type triggerPod struct {
	corev1.Pod
}

func (p *triggerPod) DeepCopyObject() runtime.Object {
	return &triggerPod{Pod: *p.Pod.DeepCopy()}
}

func (p *triggerPod) Has(field string) bool {
	return field == "status.phase"
}

func (p *triggerPod) Get(field string) string {
	if p.Has(field) {
		return string(p.Status.Phase)
	}
	return ""
}

type triggerRecorder struct {
	keys []string
}

func (r *triggerRecorder) Trigger(_ context.Context, _ schema.GroupVersionKind, key string, _ time.Duration) error {
	r.keys = append(r.keys, key)
	return nil
}

func newTriggerTestQueue() (*triggers, *triggerRecorder) {
	recorder := &triggerRecorder{}
	return &triggers{
		triggerLock: sync.NewCond(&sync.Mutex{}),
		// Tests explicitly drain the queue instead of starting the permanent worker.
		triggerRunning: true,
		trigger:        recorder,
	}, recorder
}

func triggerTestRequest() Request {
	return Request{
		Ctx: context.Background(), GVK: corev1.SchemeGroupVersion.WithKind("Pod"),
		Namespace: "test", Name: "source", Key: "test/source",
		Object: &triggerPod{Pod: corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: "test", Name: "source", Labels: map[string]string{"state": "ready"},
			},
			Status: corev1.PodStatus{
				Phase:      corev1.PodRunning,
				Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
			},
		}},
	}
}

func drainTriggerTestQueue(m *triggers) map[triggerKey]kclient.Object {
	m.triggerLock.L.Lock()
	defer m.triggerLock.L.Unlock()
	pending := m.toTrigger
	m.toTrigger = nil
	return pending
}

func TestTriggerSnapshotIsolation(t *testing.T) {
	m, _ := newTriggerTestQueue()
	req := triggerTestRequest()
	m.Trigger(req)
	original := req.Object.(*triggerPod)
	original.Labels["state"] = "changed"
	original.Status.Conditions[0].Status = corev1.ConditionFalse
	pending := drainTriggerTestQueue(m)
	snapshot := pending[triggerKey{req.Name, req.Namespace, req.GVK}].(*triggerPod)
	if snapshot == original || snapshot.Labels["state"] != "ready" || snapshot.Status.Conditions[0].Status != corev1.ConditionTrue {
		t.Fatal("queued object must retain an independent, deep enqueue-time snapshot")
	}
}

func TestTriggerSnapshotMatching(t *testing.T) {
	cases := []struct {
		name    string
		matcher objectMatcher
		want    int
	}{
		{"label", objectMatcher{Selector: labels.SelectorFromSet(labels.Set{"state": "ready"})}, 1},
		{"field", objectMatcher{Fields: fields.OneTermEqualSelector("status.phase", "Running")}, 1},
		{"direct", objectMatcher{Namespace: "test", Name: "source"}, 1},
		{"namespace", objectMatcher{Namespace: "test"}, 1},
		{"wrong namespace", objectMatcher{Namespace: "other"}, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m, recorder := newTriggerTestQueue()
			req := triggerTestRequest()
			m.register(req.GVK, "test/target", req.GVK, tc.matcher)
			m.Trigger(req)
			req.Object.SetLabels(map[string]string{"state": "changed"})
			req.Object.(*triggerPod).Status.Phase = corev1.PodFailed
			m.process(req.Ctx, drainTriggerTestQueue(m))
			if len(recorder.keys) != tc.want {
				t.Fatalf("got %d triggers, want %d", len(recorder.keys), tc.want)
			}
		})
	}
}

func TestTriggerSnapshotCoalescing(t *testing.T) {
	m, _ := newTriggerTestQueue()
	req := triggerTestRequest()
	m.Trigger(req)
	req.Object.SetLabels(map[string]string{"state": "latest"})
	m.Trigger(req)
	req.Object.SetLabels(map[string]string{"state": "after enqueue"})
	pending := drainTriggerTestQueue(m)
	if len(pending) != 1 || pending[triggerKey{req.Name, req.Namespace, req.GVK}].GetLabels()["state"] != "latest" {
		t.Fatal("coalescing must retain the latest enqueue-time snapshot")
	}
}

func TestTriggerDeletion(t *testing.T) {
	m, recorder := newTriggerTestQueue()
	req := triggerTestRequest()
	m.register(req.GVK, "test/target", req.GVK, objectMatcher{Namespace: req.Namespace, Name: req.Name})
	m.register(req.GVK, req.Key, req.GVK, objectMatcher{Selector: labels.Everything()})
	m.Trigger(req)
	m.UnregisterAndTrigger(req)
	pending := drainTriggerTestQueue(m)
	if obj, ok := pending[triggerKey{req.Name, req.Namespace, req.GVK}]; !ok || obj != nil {
		t.Fatal("deletion must replace a queued snapshot with a nil marker")
	}
	m.process(req.Ctx, pending)
	if len(recorder.keys) != 1 || recorder.keys[0] != "test/target" {
		t.Fatalf("deletion must trigger the direct dependent only: %v", recorder.keys)
	}
	recorder.keys = nil
	m.Trigger(req)
	m.process(req.Ctx, drainTriggerTestQueue(m))
	if len(recorder.keys) != 0 {
		t.Fatal("deletion must unregister source and target matchers")
	}
}

func TestTriggerNilObject(t *testing.T) {
	m, _ := newTriggerTestQueue()
	req := triggerTestRequest()
	req.Object = nil
	m.Trigger(req)
	if obj, ok := drainTriggerTestQueue(m)[triggerKey{req.Name, req.Namespace, req.GVK}]; !ok || obj != nil {
		t.Fatal("nil enqueue must preserve the deletion marker")
	}
}

func TestTriggerConcurrentCallerMutation(t *testing.T) {
	m, recorder := newTriggerTestQueue()
	req := triggerTestRequest()
	m.register(req.GVK, "test/target", req.GVK, objectMatcher{
		Selector: labels.SelectorFromSet(labels.Set{"state": "ready"}),
		Fields:   fields.OneTermEqualSelector("status.phase", "Running"),
	})
	m.Trigger(req)
	pending := drainTriggerTestQueue(m)
	start, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		<-start
		for range 1000 {
			req.Object.SetLabels(map[string]string{"state": "changed"})
			req.Object.(*triggerPod).Status.Phase = corev1.PodFailed
		}
	}()
	close(start)
	for range 1000 {
		m.process(req.Ctx, pending)
	}
	<-done
	if len(recorder.keys) != 1000 {
		t.Fatalf("matching must retain the snapshot during caller mutation: got %d triggers", len(recorder.keys))
	}
}
