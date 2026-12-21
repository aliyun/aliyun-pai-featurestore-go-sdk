package dao

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/aliyun/aliyun-pai-featurestore-go-sdk/v2/api"
	"github.com/aliyun/aliyun-pai-featurestore-go-sdk/v2/constants"
	"github.com/aliyun/aliyun-pai-featurestore-go-sdk/v2/datasource/featuredb"
	fb "github.com/aliyun/aliyun-pai-featurestore-go-sdk/v2/datasource/featuredb/fdbserverfb"
	flatbuffers "github.com/google/flatbuffers/go"
)

// Exercise the KKV wire format without changing the shared FeatureDB client.
type sequenceTransport func(*http.Request) (*http.Response, error)

func (f sequenceTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	defer req.Body.Close()
	return f(req)
}

func sequenceTestDAO(transport sequenceTransport) *FeatureViewFeatureDBDao {
	return &FeatureViewFeatureDBDao{
		featureDBClient: &featuredb.FeatureDBClient{Client: &http.Client{Transport: transport}},
		fields:          []string{"category"},
		fieldTypeMap:    map[string]constants.FSType{"category": constants.FS_STRING},
	}
}

func sequenceBlock(value []byte, ids ...string) []byte {
	b := flatbuffers.NewBuilder(128)
	rows := make([]flatbuffers.UOffsetT, len(ids))
	for i, id := range ids {
		pk := b.CreateString("u\x1dclick")
		sk := b.CreateString(id)
		v := b.CreateByteVector(value)
		fb.KKVDataStart(b)
		fb.KKVDataAddPk(b, pk)
		fb.KKVDataAddSk(b, sk)
		fb.KKVDataAddEventTimestamp(b, int64(1000-i))
		fb.KKVDataAddPlayTime(b, 1.5)
		fb.KKVDataAddValue(b, v)
		rows[i] = fb.KKVDataEnd(b)
	}
	fb.KKVRecordBlockStartValuesVector(b, len(rows))
	for i := len(rows) - 1; i >= 0; i-- {
		b.PrependUOffsetT(rows[i])
	}
	values := b.EndVector(len(rows))
	fb.KKVRecordBlockStart(b)
	fb.KKVRecordBlockAddValues(b, values)
	fb.FinishSizePrefixedKKVRecordBlockBuffer(b, fb.KKVRecordBlockEnd(b))
	return b.FinishedBytes()
}

func TestFeatureDBSequenceReads(t *testing.T) {
	config := api.FeatureViewSeqConfig{
		ItemIdField: "item", EventField: "event", TimestampField: "time", DeduplicationMethodNum: 1,
	}
	selected := []*api.SeqConfig{{OnlineSeqName: "click", SeqEvent: "click", SeqLen: 2}}
	empty := map[string]any{
		"uid": "u", "click": "", "click__item": "", "click__event": "", "click__time": "", "click__ts": "",
	}
	for _, mode := range []string{"ordinary", "aggregated"} {
		t.Run(mode, func(t *testing.T) {
			read := func(d *FeatureViewFeatureDBDao, cfg api.FeatureViewSeqConfig) (map[string]any, error) {
				if mode == "aggregated" {
					return d.GetUserAggregatedSequenceFeatureWithContext(t.Context(), []any{"u", "u2"}, "uid", cfg, selected)
				}
				rows, err := d.GetUserSequenceFeatureWithContext(t.Context(), []any{"u"}, "uid", cfg, selected)
				if len(rows) == 0 {
					return nil, err
				}
				return rows[0], err
			}

			for _, tc := range []struct {
				name    string
				status  int
				body    []byte
				filter  string
				wantErr string
			}{
				{"no rows", 200, sequenceBlock(nil), "", ""},
				{"zero length block", 200, []byte{0, 0, 0, 0}, "", ""},
				{"all filtered", 200, sequenceBlock(nil, "A"), "click:2", ""},
				{"http failure", 503, []byte(`{"message":"unavailable"}`), "", "batch_get_kkv returned HTTP 503: unavailable"},
				{"non JSON failure", 400, []byte("bad request"), "", "batch_get_kkv returned HTTP 400"},
				{"missing payload", 200, []byte{16, 0, 0, 0}, "", "unexpected EOF"},
				{"truncated after valid rows", 200, append(sequenceBlock(nil, "A"), 16, 0, 0, 0), "", "unexpected EOF"},
				{"invalid block", 200, []byte{1, 0, 0, 0, 0}, "", "invalid block"},
				{"truncated version", 200, sequenceBlock([]byte{'F'}, "A"), "", "unexpected EOF"},
				{"unknown protocol", 200, sequenceBlock([]byte("X1"), "A"), "", "unsupported"},
				{"truncated field", 200, sequenceBlock([]byte{'F', '1', 0, 3, 0, 0, 0, 'x'}, "A"), "", "unexpected EOF"},
			} {
				t.Run(tc.name, func(t *testing.T) {
					d := sequenceTestDAO(func(*http.Request) (*http.Response, error) {
						return &http.Response{StatusCode: tc.status, Body: io.NopCloser(bytes.NewReader(tc.body))}, nil
					})
					cfg := config
					cfg.PlayTimeFilter = tc.filter
					got, err := read(d, cfg)
					if tc.wantErr != "" {
						if err == nil || !strings.Contains(err.Error(), tc.wantErr) || got != nil {
							t.Fatalf("want nil result and error containing %q, got %#v, %v", tc.wantErr, got, err)
						}
					} else if err != nil || !maps.Equal(got, empty) {
						t.Fatalf("want complete empty sequence, got %#v, %v", got, err)
					}
				})
			}
			t.Run("timeout", func(t *testing.T) {
				d := sequenceTestDAO(func(*http.Request) (*http.Response, error) { return nil, context.DeadlineExceeded })
				got, err := read(d, config)
				if !errors.Is(err, context.DeadlineExceeded) || got != nil {
					t.Fatalf("want timeout without features, got %#v, %v", got, err)
				}
			})

			// Check both completion orders for concurrent empty and non-empty reads.
			for _, emptyLast := range []bool{true, false} {
				var ready sync.WaitGroup
				ready.Add(2)
				responses := make(chan []byte)
				d := sequenceTestDAO(func(*http.Request) (*http.Response, error) {
					ready.Done()
					return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(<-responses))}, nil
				})
				results := make(chan map[string]any, 2)
				for range 2 {
					go func() {
						got, err := read(d, config)
						if err != nil {
							t.Error(err)
						}
						results <- got
					}()
				}
				ready.Wait()
				user := make(map[string]any)
				for _, isEmpty := range []bool{!emptyLast, emptyLast} {
					if isEmpty {
						responses <- sequenceBlock(nil)
					} else {
						responses <- sequenceBlock(nil, "A", "B", "C")
					}
					maps.Copy(user, <-results)
					ages, _ := user["click__ts"].(string)
					if isEmpty {
						if !maps.Equal(user, empty) {
							t.Errorf("stale sequence after empty read: %#v", user)
						}
					} else if user["click"] != "A;B" || user["click__item"] != "A;B" ||
						user["click__event"] != "click;click" || user["click__time"] != "1000;999" ||
						strings.Count(ages, ";") != 1 {
						t.Errorf("unexpected non-empty sequence: %#v", user)
					}
				}
			}
		})
	}
}

func TestFeatureDBSequenceFieldIsolation(t *testing.T) {
	config := api.FeatureViewSeqConfig{
		ItemIdField: "item", EventField: "event", TimestampField: "time", DeduplicationMethodNum: 1,
		SeqConfig: []*api.SeqConfig{
			{OnlineSeqName: "click", SeqEvent: "click", SeqLen: 2, OnlineBehaviorTableFields: []string{"category"}},
			{OnlineSeqName: "buy", SeqEvent: "buy", SeqLen: 1, OnlineBehaviorTableFields: []string{"price", "price", "item"}},
			{OnlineSeqName: "buy_long", SeqEvent: "buy", SeqLen: 5, OnlineBehaviorTableFields: []string{"brand"}},
			{OnlineSeqName: "unrequested", SeqEvent: "buy", SeqLen: 10},
		},
	}
	d := sequenceTestDAO(func(req *http.Request) (*http.Response, error) {
		var query FeatureDBBatchGetKKVRequest
		if err := json.NewDecoder(req.Body).Decode(&query); err != nil {
			return nil, err
		}
		var body []byte
		switch query.PKs[0] {
		case "u\x1dclick":
			body = sequenceBlock([]byte{'F', '1', 0, 1, 0, 0, 0, 'C'}, "A")
		case "u\x1dbuy":
			body = sequenceBlock(nil)
		default:
			return nil, errors.New("unexpected event")
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(body))}, nil
	})
	rows, err := d.GetUserSequenceFeatureWithContext(t.Context(), []any{"u"}, "uid", config, config.SeqConfig[:3])
	if err != nil || len(rows) != 1 {
		t.Fatalf("got %#v, %v", rows, err)
	}
	got := rows[0]
	if age, _ := got["click__ts"].(string); age == "" {
		t.Fatalf("missing age for click: %#v", got)
	}
	want := map[string]any{
		"uid": "u", "click": "A", "click__item": "A", "click__event": "click",
		"click__time": "1000", "click__ts": got["click__ts"], "click__category": "C",
		"buy": "", "buy__item": "", "buy__event": "", "buy__time": "", "buy__ts": "", "buy__price": "",
		"buy_long": "", "buy_long__item": "", "buy_long__event": "", "buy_long__time": "", "buy_long__ts": "", "buy_long__brand": "",
	}
	if !maps.Equal(got, want) {
		t.Fatalf("got %#v, want %#v", got, want)
	}
}
