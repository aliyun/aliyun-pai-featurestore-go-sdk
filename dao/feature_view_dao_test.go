package dao

import (
	"fmt"
	"maps"
	"reflect"
	"strings"
	"testing"

	"github.com/aliyun/aliyun-pai-featurestore-go-sdk/v2/api"
)

func TestFeatureDBSequenceReplacement(t *testing.T) {
	config := api.FeatureViewSeqConfig{
		ItemIdField: "country_goods_id", EventField: "event", TimestampField: "event_unix_time",
		PlayTimeField: "play_time", SequenceDelimiter: "::",
	}
	selected := &api.SeqConfig{
		OnlineSeqName: "click_20_seq", SeqLen: 20,
		OnlineBehaviorTableFields: []string{"country_goods_id", "ts", "category"},
	}
	// Updating one sequence must preserve unrelated fields.
	user := map[string]any{"buy": "B", "buy__event": "buy"}
	for _, n := range []int{2, 0, 0, 2, 13} {
		var rows []*sequenceInfo
		var ids, events, timestamps, ages, playTimes, categories []string
		for i := 0; i < n; i++ {
			id := fmt.Sprintf("item%d", i)
			category := fmt.Sprintf("c%d", i)
			rows = append(rows, &sequenceInfo{
				itemId: id, event: "click", timestamp: int64(900 - i), playTime: float64(i) + 0.5,
				onlineBehaviourTableFieldsMap: map[string]string{"category": category},
			})
			ids = append(ids, id)
			events = append(events, "click")
			timestamps = append(timestamps, fmt.Sprint(900-i))
			ages = append(ages, fmt.Sprint(100+i))
			playTimes = append(playTimes, fmt.Sprintf("%d.50", i))
			categories = append(categories, category)
		}
		want := map[string]any{
			"click_20_seq":                   strings.Join(ids, "::"),
			"click_20_seq__country_goods_id": strings.Join(ids, "::"),
			"click_20_seq__event":            strings.Join(events, "::"),
			"click_20_seq__event_unix_time":  strings.Join(timestamps, "::"),
			"click_20_seq__ts":               strings.Join(ages, "::"),
			"click_20_seq__play_time":        strings.Join(playTimes, "::"),
			"click_20_seq__category":         strings.Join(categories, "::"),
		}
		got := makeSequenceFeatures4FeatureDB(rows, selected, config, 1000)
		if !maps.Equal(got, want) {
			t.Errorf("%d rows: got %#v, want %#v", n, got, want)
		}
		maps.Copy(user, got)
		want["buy"], want["buy__event"] = "B", "buy"
		if !maps.Equal(user, want) {
			t.Fatalf("after merging %d rows: got %#v, want %#v", n, user, want)
		}
	}
}

func TestSequenceDelimiter(t *testing.T) {
	sequences := []*sequenceInfo{
		{itemId: "a", event: "click", timestamp: 1000, playTime: 1.5, customFieldValue: "s1", onlineBehaviourTableFieldsMap: map[string]string{"category": "c1"}},
		{itemId: "b", event: "buy", timestamp: 900, playTime: 2.5, customFieldValue: "s2", onlineBehaviourTableFieldsMap: map[string]string{"category": "c2"}},
	}
	seqConfig := &api.SeqConfig{OnlineSeqName: "seq", SeqLen: 2, OnlineBehaviorTableFields: []string{"category"}}
	for _, mode := range []string{"standard", "featuredb", "dlrm_hstu"} {
		for _, delimiter := range []string{"", ",", "::"} {
			t.Run(mode+"/"+delimiter, func(t *testing.T) {
				config := api.FeatureViewSeqConfig{
					ItemIdField: "item_id", EventField: "event", TimestampField: "timestamp", PlayTimeField: "play_time",
					DeduplicationMethodNum: 1, CustomDeduplicationField: "session_id", SequenceDelimiter: delimiter,
				}
				sep := delimiter
				if sep == "" {
					sep = ";"
				}
				want := map[string]interface{}{
					"seq":            strings.Join([]string{"a", "b"}, sep),
					"seq__item_id":   strings.Join([]string{"a", "b"}, sep),
					"seq__timestamp": strings.Join([]string{"1000", "900"}, sep),
					"seq__play_time": strings.Join([]string{"1.50", "2.50"}, sep),
					"seq__ts":        strings.Join([]string{"100", "200"}, sep),
					"seq__event":     strings.Join([]string{"click", "buy"}, sep),
				}
				var got map[string]interface{}
				switch mode {
				case "standard":
					got = makeSequenceFeatures(nil, sequences, seqConfig, config, 1100)
				case "featuredb":
					want["seq__category"] = strings.Join([]string{"c1", "c2"}, sep)
					got = makeSequenceFeatures4FeatureDB(sequences, seqConfig, config, 1100)
				case "dlrm_hstu":
					want["seq__category"] = strings.Join([]string{"c1", "c2"}, sep)
					want["seq__session_id"] = strings.Join([]string{"s1", "s2"}, sep)
					want["seq__event"] = strings.Join([]string{"click|view", "buy"}, sep)
					input := append([]*sequenceInfo{}, sequences...)
					input = append(input, &sequenceInfo{itemId: "a", event: "view", timestamp: 950, customFieldValue: "s1"})
					got = makeSequenceFeatures4DlrmHSTU(input, seqConfig, config, 1100, 2)
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("got %#v, want %#v", got, want)
				}
			})
		}
	}
}
