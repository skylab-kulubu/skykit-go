package events

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	amqp "github.com/rabbitmq/amqp091-go"
)

// A CloudEvent in the AMQP binding's binary mode (ADR-0071, 2026-12-04
// addendum): the attributes are headers, the body is the data.
func binaryHeaders(extra map[string]any) map[string]any {
	h := map[string]any{
		"cloudEvents_specversion": "1.0",
		"cloudEvents_id":          "0192f0c4-1111-7000-8000-000000000009",
		"cloudEvents_source":      "https://forms.yildizskylab.com",
		"cloudEvents_type":        "com.yildizskylab.forms.form.updated",
		"cloudEvents_time":        "2026-12-04T12:00:00Z",
		"cloudEvents_subject":     "forms/f-1",
		"cloudEvents_dataschema":  "tag:yildizskylab.com,2026:schema:forms.form.updated:1",
	}
	for k, v := range extra {
		if v == nil {
			delete(h, k)
		} else {
			h[k] = v
		}
	}
	return h
}

func TestDecodeCloudEventBinaryMode(t *testing.T) {
	body := []byte(`{"formId":"f-1","status":"closed","version":4}`)
	for name, m := range map[string]Message{
		"content-type application/json": {Body: body, ContentType: "application/json; charset=utf-8", Headers: binaryHeaders(nil)},
		"no content-type":               {Body: body, Headers: binaryHeaders(nil)},
		"the colon separator": {Body: body, ContentType: "application/json", Headers: map[string]any{
			"cloudEvents:specversion": "1.0", "cloudEvents:id": "0192f0c4-1111-7000-8000-000000000009",
			"cloudEvents:source": "https://forms.yildizskylab.com", "cloudEvents:type": "com.yildizskylab.forms.form.updated",
			"cloudEvents:time": "2026-12-04T12:00:00Z", "cloudEvents:subject": "forms/f-1",
			"cloudEvents:dataschema": "tag:yildizskylab.com,2026:schema:forms.form.updated:1",
		}},
		"time as an AMQP timestamp": {Body: body, ContentType: "application/json",
			Headers: binaryHeaders(map[string]any{"cloudEvents_time": time.Date(2026, 12, 4, 15, 0, 0, 0, time.FixedZone("TR", 3*3600))})},
	} {
		t.Run(name, func(t *testing.T) {
			e, err := DecodeCloudEvent(m)
			if err != nil {
				t.Fatal(err)
			}
			if e.ID != "0192f0c4-1111-7000-8000-000000000009" || e.Source != "https://forms.yildizskylab.com" ||
				e.Type != "com.yildizskylab.forms.form.updated" || e.Subject != "forms/f-1" ||
				!e.Time.Equal(time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)) || string(e.Data) != string(body) {
				t.Fatalf("event = %+v", e)
			}
			if v, ok := e.SchemaVersion(); !ok || v != 1 {
				t.Fatalf("schema version = %d %v", v, ok)
			}
		})
	}
}

func TestDecodeCloudEventBinaryModeTraceParent(t *testing.T) {
	const tp = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
	e, err := DecodeCloudEvent(Message{Body: []byte(`{}`), ContentType: "application/json",
		Headers: binaryHeaders(map[string]any{"cloudEvents_traceparent": tp})})
	if err != nil || e.TraceParent != tp {
		t.Fatalf("event = %+v, err = %v", e, err)
	}
	e, err = DecodeCloudEvent(Message{Body: []byte(`{}`), ContentType: "application/json",
		Headers: binaryHeaders(map[string]any{"cloudEvents_traceparent": "nonsense"})})
	if err != nil || e.TraceParent != "" {
		t.Fatalf("an invalid traceparent: event = %+v, err = %v", e, err)
	}
}

func TestDecodeCloudEventBinaryModeRefuses(t *testing.T) {
	body := []byte(`{"formId":"f-1"}`)
	for name, m := range map[string]Message{
		"no CloudEvents headers":   {Body: body, ContentType: "application/json"},
		"old spec":                 {Body: body, ContentType: "application/json", Headers: binaryHeaders(map[string]any{"cloudEvents_specversion": "0.3"})},
		"no id":                    {Body: body, Headers: binaryHeaders(map[string]any{"cloudEvents_id": nil})},
		"no source":                {Body: body, Headers: binaryHeaders(map[string]any{"cloudEvents_source": nil})},
		"no type":                  {Body: body, Headers: binaryHeaders(map[string]any{"cloudEvents_type": nil})},
		"long id":                  {Body: body, Headers: binaryHeaders(map[string]any{"cloudEvents_id": strings.Repeat("x", MaxAttribute+1)})},
		"an id that is a number":   {Body: body, Headers: binaryHeaders(map[string]any{"cloudEvents_id": int64(7)})},
		"bad time":                 {Body: body, Headers: binaryHeaders(map[string]any{"cloudEvents_time": "yesterday"})},
		"xml data":                 {Body: []byte(`<a/>`), ContentType: "application/xml", Headers: binaryHeaders(nil)},
		"data that is not JSON":    {Body: []byte(`{"formId":`), ContentType: "application/json", Headers: binaryHeaders(nil)},
		"an event format not JSON": {Body: body, ContentType: "application/cloudevents+avro", Headers: binaryHeaders(nil)},
	} {
		if _, err := DecodeCloudEvent(m); !errors.Is(err, ErrInvalidEnvelope) {
			t.Fatalf("%s: err = %v", name, err)
		}
	}
}

// A structured event wins over stray headers: the content-type says the mode.
func TestDecodeCloudEventStructuredModeIgnoresHeaders(t *testing.T) {
	e, err := DecodeCloudEvent(Message{Body: []byte(validEvent), ContentType: CloudEventsContentType,
		Headers: binaryHeaders(map[string]any{"cloudEvents_id": "other"})})
	if err != nil || e.ID != "0192f0c4-1111-7000-8000-000000000001" {
		t.Fatalf("event = %+v, err = %v", e, err)
	}
}

// A delayed retry's copy keeps the CloudEvents headers: in binary mode they
// are the event's attributes, so the copy is decoded as the same event.
func TestRetryCopyKeepsCloudEventsHeaders(t *testing.T) {
	headers := amqp.Table{}
	for k, v := range binaryHeaders(nil) {
		headers[k] = v
	}
	body := []byte(`{"formId":"f-1"}`)
	c := retryCopy(amqp.Delivery{Exchange: "forms.events", RoutingKey: "forms.form.updated", Headers: headers,
		ContentType: "application/json", MessageId: "0192f0c4-1111-7000-8000-000000000009", Body: body}, 1, testRetryExchange)
	e, err := DecodeCloudEvent(Message{Body: c.Body, ContentType: c.ContentType, MessageID: c.MessageId,
		Headers: c.Headers, RoutingKey: "forms.form.updated"})
	if err != nil || e.ID != "0192f0c4-1111-7000-8000-000000000009" || e.Source != "https://forms.yildizskylab.com" || string(e.Data) != string(body) {
		t.Fatalf("copy read as %+v, err = %v", e, err)
	}
}

// The migration's last step waits for no legacy envelope: an event the
// decoder marks Legacy (Keycloak's body without headers, in core's decoder)
// is counted and logged; any other is not.
func TestLegacyEnvelopesAreCounted(t *testing.T) {
	c, s, logs := testConsumer(t, &memoryStore{}, func(context.Context, pgx.Tx, Event) error { return nil })
	s.Decode = func(m Message) (Event, error) {
		e, err := DecodeCloudEvent(m)
		e.Legacy = m.AppID == "legacy"
		return e, err
	}
	old, _ := delivery(event("e-old"), false)
	old.AppId = "legacy"
	c.deliver(context.Background(), s, old)
	current, _ := delivery(event("e-new"), false)
	c.deliver(context.Background(), s, current)
	if got := c.Prometheus(); !strings.Contains(got, `skylab_events_legacy_envelope_total{queue="core.test"} 1`) {
		t.Fatalf("metrics:\n%s", got)
	}
	if n := strings.Count(strings.Join(*logs, "\n"), `"event":"events_legacy_envelope"`); n != 1 {
		t.Fatalf("%d legacy log lines: %v", n, *logs)
	}
}
