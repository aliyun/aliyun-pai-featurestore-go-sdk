package dao

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sort"
	"strconv"
	"strings"

	"github.com/aliyun/aliyun-pai-featurestore-go-sdk/v2/api"
	"github.com/aliyun/aliyun-pai-featurestore-go-sdk/v2/constants"
	"github.com/aliyun/aliyun-pai-featurestore-go-sdk/v2/utils"
	"github.com/expr-lang/expr/ast"
	"github.com/expr-lang/expr/parser"
)

type FeatureViewDao interface {
	GetFeatures(keys []interface{}, selectFields []string, weight int) ([]map[string]interface{}, error)
	GetUserSequenceFeature(keys []interface{}, userIdField string, sequenceConfig api.FeatureViewSeqConfig, onlineConfig []*api.SeqConfig) ([]map[string]interface{}, error)
	GetUserAggregatedSequenceFeature(keys []interface{}, userIdField string, sequenceConfig api.FeatureViewSeqConfig, onlineConfig []*api.SeqConfig) (map[string]interface{}, error)
	GetUserBehaviorFeature(userIds []interface{}, events []interface{}, selectFields []string, sequenceConfig api.FeatureViewSeqConfig) ([]map[string]interface{}, error)

	GetFeaturesWithContext(ctx context.Context, keys []interface{}, selectFields []string, weight int) ([]map[string]interface{}, error)
	GetUserSequenceFeatureWithContext(ctx context.Context, keys []interface{}, userIdField string, sequenceConfig api.FeatureViewSeqConfig, onlineConfig []*api.SeqConfig) ([]map[string]interface{}, error)
	GetUserAggregatedSequenceFeatureWithContext(ctx context.Context, keys []interface{}, userIdField string, sequenceConfig api.FeatureViewSeqConfig, onlineConfig []*api.SeqConfig) (map[string]interface{}, error)
	GetUserBehaviorFeatureWithContext(ctx context.Context, userIds []interface{}, events []interface{}, selectFields []string, sequenceConfig api.FeatureViewSeqConfig) ([]map[string]interface{}, error)
	// WarmUpUserSequenceFeature returns immediately; the warm-up runs in the background, may be dropped under load, and is never retried.
	WarmUpUserSequenceFeature(keys []interface{}, onlineConfig []*api.SeqConfig)

	RowCount(string) int
	RowCountIds(string) ([]string, int, error)
	ScanAndIterateData(filter string, ch chan<- string) ([]string, error)
	WriteFeatures(data []map[string]interface{})
	// WriteFeaturesDirect synchronously writes rows via FeatureDB's
	// /write_direct endpoint. Only FeatureViewFeatureDBDao implements
	// this; other DAOs return an error.
	WriteFeaturesDirect(data []map[string]interface{}) error
	WriteFlush()

	// Close releases resources held by the DAO, such as background
	// goroutines and timers. It is idempotent and safe to call from
	// multiple goroutines. Implementations that hold no such resources
	// (see UnimplementedFeatureViewDao) can rely on the default no-op.
	Close()
}

type UnimplementedFeatureViewDao struct {
}

func (d *UnimplementedFeatureViewDao) GetFeatures(keys []interface{}, selectFields []string, weight int) ([]map[string]interface{}, error) {
	return d.GetFeaturesWithContext(context.Background(), keys, selectFields, weight)
}
func (d *UnimplementedFeatureViewDao) GetUserSequenceFeature(keys []interface{}, userIdField string, sequenceConfig api.FeatureViewSeqConfig, onlineConfig []*api.SeqConfig) ([]map[string]interface{}, error) {
	return d.GetUserSequenceFeatureWithContext(context.Background(), keys, userIdField, sequenceConfig, onlineConfig)
}
func (d *UnimplementedFeatureViewDao) GetUserAggregatedSequenceFeature(keys []interface{}, userIdField string, sequenceConfig api.FeatureViewSeqConfig, onlineConfig []*api.SeqConfig) (map[string]interface{}, error) {
	return d.GetUserAggregatedSequenceFeatureWithContext(context.Background(), keys, userIdField, sequenceConfig, onlineConfig)
}
func (d *UnimplementedFeatureViewDao) GetUserBehaviorFeature(userIds []interface{}, events []interface{}, selectFields []string, sequenceConfig api.FeatureViewSeqConfig) ([]map[string]interface{}, error) {
	return d.GetUserBehaviorFeatureWithContext(context.Background(), userIds, events, selectFields, sequenceConfig)
}

func (d *UnimplementedFeatureViewDao) GetFeaturesWithContext(ctx context.Context, keys []interface{}, selectFields []string, weight int) ([]map[string]interface{}, error) {
	return nil, nil
}
func (d *UnimplementedFeatureViewDao) GetUserSequenceFeatureWithContext(ctx context.Context, keys []interface{}, userIdField string, sequenceConfig api.FeatureViewSeqConfig, onlineConfig []*api.SeqConfig) ([]map[string]interface{}, error) {
	return nil, nil
}
func (d *UnimplementedFeatureViewDao) GetUserAggregatedSequenceFeatureWithContext(ctx context.Context, keys []interface{}, userIdField string, sequenceConfig api.FeatureViewSeqConfig, onlineConfig []*api.SeqConfig) (map[string]interface{}, error) {
	return nil, nil
}
func (d *UnimplementedFeatureViewDao) GetUserBehaviorFeatureWithContext(ctx context.Context, userIds []interface{}, events []interface{}, selectFields []string, sequenceConfig api.FeatureViewSeqConfig) ([]map[string]interface{}, error) {
	return nil, nil
}
func (d *UnimplementedFeatureViewDao) WarmUpUserSequenceFeature(keys []interface{}, onlineConfig []*api.SeqConfig) {
}

func (d *UnimplementedFeatureViewDao) RowCount(string) int {
	return 0
}
func (d *UnimplementedFeatureViewDao) RowCountIds(string) ([]string, int, error) {
	return nil, 0, nil
}
func (d *UnimplementedFeatureViewDao) ScanAndIterateData(filter string, ch chan<- string) ([]string, error) {
	return nil, nil
}

func (d *UnimplementedFeatureViewDao) WriteFeatures(data []map[string]interface{}) {}

func (d *UnimplementedFeatureViewDao) WriteFeaturesDirect(data []map[string]interface{}) error {
	return errors.New("WriteFeaturesDirect is only supported by FeatureDB-backed feature views")
}

func (d *UnimplementedFeatureViewDao) WriteFlush() {}

func (d *UnimplementedFeatureViewDao) Close() {}

func NewFeatureViewDao(config DaoConfig) FeatureViewDao {
	if config.DatasourceType == constants.Datasource_Type_Hologres {
		return NewFeatureViewHologresDao(config)
	} else if config.DatasourceType == constants.Datasource_Type_IGraph {
		return NewFeatureViewIGraphDao(config)
	} else if config.DatasourceType == constants.Datasource_Type_TableStore {
		return NewFeatureViewTableStoreDao(config)
	} else if config.DatasourceType == constants.Datasource_Type_FeatureDB {
		return NewFeatureViewFeatureDBDao(config)
	}

	panic("not found FeatureViewDao implement")
}

type sequenceInfo struct {
	itemId                        string
	event                         string
	playTime                      float64
	timestamp                     int64
	customFieldValue              string
	onlineBehaviourTableFieldsMap map[string]string
}

func makePlayTimeMap(playTimeFilter string) map[string]float64 {
	sequencePlayTimeMap := make(map[string]float64)
	if playTimeFilter != "" {
		playTimes := strings.Split(playTimeFilter, ";")
		for _, eventTime := range playTimes {
			strs := strings.Split(eventTime, ":")
			if len(strs) == 2 {
				if t, err := strconv.ParseFloat(strs[1], 64); err == nil {
					sequencePlayTimeMap[strs[0]] = t
				}
			}
		}
	}

	return sequencePlayTimeMap
}

func makeSequenceFeatures(offlineSequences, onlineSequences []*sequenceInfo, seqConfig *api.SeqConfig, sequenceConfig api.FeatureViewSeqConfig, currTime int64) map[string]interface{} {
	//combine offlineSequences and onlineSequences
	if len(offlineSequences) > 0 {
		index := 0
		for index < len(onlineSequences) {
			if onlineSequences[index].timestamp < offlineSequences[0].timestamp {
				break
			}
			index++
		}

		onlineSequences = onlineSequences[:index]
		onlineSequences = append(onlineSequences, offlineSequences...)
		if len(onlineSequences) > seqConfig.SeqLen {
			onlineSequences = onlineSequences[:seqConfig.SeqLen]
		}
	}

	//produce seqeunce feature correspond to easyrec processor
	sequencesValueMap := make(map[string][]string)
	sequenceMap := make(map[string]struct{})

	for _, seq := range onlineSequences {
		var key string
		switch sequenceConfig.DeduplicationMethodNum {
		case 1:
			key = fmt.Sprintf("%s#%s", seq.itemId, seq.event)
		case 2:
			key = fmt.Sprintf("%s#%s#%d", seq.itemId, seq.event, seq.timestamp)
		}
		if _, exist := sequenceMap[key]; !exist {
			sequenceMap[key] = struct{}{}
			sequencesValueMap[sequenceConfig.ItemIdField] = append(sequencesValueMap[sequenceConfig.ItemIdField], seq.itemId)
			sequencesValueMap[sequenceConfig.TimestampField] = append(sequencesValueMap[sequenceConfig.TimestampField], fmt.Sprintf("%d", seq.timestamp))
			sequencesValueMap[sequenceConfig.EventField] = append(sequencesValueMap[sequenceConfig.EventField], seq.event)
			if sequenceConfig.PlayTimeField != "" {
				sequencesValueMap[sequenceConfig.PlayTimeField] = append(sequencesValueMap[sequenceConfig.PlayTimeField], fmt.Sprintf("%.2f", seq.playTime))
			}
			sequencesValueMap["ts"] = append(sequencesValueMap["ts"], fmt.Sprintf("%d", currTime-seq.timestamp))
		}
	}

	delimiter := sequenceConfig.SequenceDelimiter
	if delimiter == "" {
		delimiter = ";"
	}
	properties := make(map[string]interface{})
	for key, value := range sequencesValueMap {
		curSequenceSubName := (seqConfig.OnlineSeqName + "__" + key)
		properties[curSequenceSubName] = strings.Join(value, delimiter)
	}
	properties[seqConfig.OnlineSeqName] = strings.Join(sequencesValueMap[sequenceConfig.ItemIdField], delimiter)

	return properties

}

func buildHandledFields(sequenceConfig api.FeatureViewSeqConfig) map[string]bool {
	fields := map[string]bool{
		sequenceConfig.ItemIdField:    true,
		sequenceConfig.TimestampField: true,
		sequenceConfig.EventField:     true,
		"ts":                          true,
	}
	if sequenceConfig.PlayTimeField != "" {
		fields[sequenceConfig.PlayTimeField] = true
	}
	return fields
}

func makeSequenceFeatures4FeatureDB(sequencesInfos []*sequenceInfo, seqConfig *api.SeqConfig, sequenceConfig api.FeatureViewSeqConfig, currTime int64) map[string]interface{} {
	handledFields := buildHandledFields(sequenceConfig)
	if len(sequencesInfos) == 0 {
		// Keep the same output keys for empty and non-empty sequences.
		for _, field := range seqConfig.OnlineBehaviorTableFields {
			handledFields[field] = true
		}
		properties := make(map[string]interface{}, len(handledFields)+1)
		properties[seqConfig.OnlineSeqName] = ""
		for field := range handledFields {
			if field != "" {
				properties[seqConfig.OnlineSeqName+"__"+field] = ""
			}
		}
		return properties
	}
	sequencesValueMap := make(map[string][]string)

	for _, seq := range sequencesInfos {
		sequencesValueMap[sequenceConfig.ItemIdField] = append(sequencesValueMap[sequenceConfig.ItemIdField], seq.itemId)
		sequencesValueMap[sequenceConfig.TimestampField] = append(sequencesValueMap[sequenceConfig.TimestampField], fmt.Sprintf("%d", seq.timestamp))
		sequencesValueMap[sequenceConfig.EventField] = append(sequencesValueMap[sequenceConfig.EventField], seq.event)
		if sequenceConfig.PlayTimeField != "" {
			sequencesValueMap[sequenceConfig.PlayTimeField] = append(sequencesValueMap[sequenceConfig.PlayTimeField], fmt.Sprintf("%.2f", seq.playTime))
		}
		sequencesValueMap["ts"] = append(sequencesValueMap["ts"], fmt.Sprintf("%d", currTime-seq.timestamp))
		for _, behaviorField := range seqConfig.OnlineBehaviorTableFields {
			if handledFields[behaviorField] {
				continue
			}
			sequencesValueMap[behaviorField] = append(sequencesValueMap[behaviorField], seq.onlineBehaviourTableFieldsMap[behaviorField])
		}

	}

	delimiter := sequenceConfig.SequenceDelimiter
	if delimiter == "" {
		delimiter = ";"
	}
	properties := make(map[string]interface{})
	for key, value := range sequencesValueMap {
		curSequenceSubName := (seqConfig.OnlineSeqName + "__" + key)
		properties[curSequenceSubName] = strings.Join(value, delimiter)
	}
	properties[seqConfig.OnlineSeqName] = strings.Join(sequencesValueMap[sequenceConfig.ItemIdField], delimiter)

	return properties

}

// makeSequenceFeatures4DlrmHSTU aggregates sequence features for DlrmHSTU model.
// It groups records by (itemId, customFieldValue) and:
// - joins events with "|"
// - takes max timestamp
// - takes behavior field values from the record with max timestamp
func makeSequenceFeatures4DlrmHSTU(sequencesInfos []*sequenceInfo, seqConfig *api.SeqConfig, sequenceConfig api.FeatureViewSeqConfig, currTime int64, seqLen int) map[string]interface{} {
	type aggregatedRecord struct {
		itemId               string
		customFieldValue     string
		events               []string
		maxTimestamp         int64
		playTime             float64
		latestBehaviorFields map[string]string
	}

	// Group and aggregate by itemId + customFieldValue
	aggregateMap := make(map[string]*aggregatedRecord, len(sequencesInfos))
	orderedKeys := make([]string, 0, len(sequencesInfos))

	for _, seq := range sequencesInfos {
		key := seq.itemId + "\u001D" + seq.customFieldValue
		if agg, exists := aggregateMap[key]; exists {
			agg.events = append(agg.events, seq.event)
			if seq.timestamp > agg.maxTimestamp {
				agg.maxTimestamp = seq.timestamp
				agg.playTime = seq.playTime
				agg.latestBehaviorFields = seq.onlineBehaviourTableFieldsMap
			}
		} else {
			aggregateMap[key] = &aggregatedRecord{
				itemId:               seq.itemId,
				customFieldValue:     seq.customFieldValue,
				events:               []string{seq.event},
				maxTimestamp:         seq.timestamp,
				playTime:             seq.playTime,
				latestBehaviorFields: seq.onlineBehaviourTableFieldsMap,
			}
			orderedKeys = append(orderedKeys, key)
		}
	}

	// Truncate to seqLen after aggregation
	if seqLen > 0 && len(orderedKeys) > seqLen {
		orderedKeys = orderedKeys[:seqLen]
	}

	handledFields := buildHandledFields(sequenceConfig)
	if sequenceConfig.CustomDeduplicationField != "" {
		handledFields[sequenceConfig.CustomDeduplicationField] = true
	}

	sequencesValueMap := make(map[string][]string)
	for _, key := range orderedKeys {
		agg := aggregateMap[key]
		sequencesValueMap[sequenceConfig.ItemIdField] = append(sequencesValueMap[sequenceConfig.ItemIdField], agg.itemId)
		sequencesValueMap[sequenceConfig.TimestampField] = append(sequencesValueMap[sequenceConfig.TimestampField], fmt.Sprintf("%d", agg.maxTimestamp))
		sequencesValueMap[sequenceConfig.EventField] = append(sequencesValueMap[sequenceConfig.EventField], strings.Join(agg.events, "|"))
		if sequenceConfig.PlayTimeField != "" {
			sequencesValueMap[sequenceConfig.PlayTimeField] = append(sequencesValueMap[sequenceConfig.PlayTimeField], fmt.Sprintf("%.2f", agg.playTime))
		}
		sequencesValueMap["ts"] = append(sequencesValueMap["ts"], fmt.Sprintf("%d", currTime-agg.maxTimestamp))
		if sequenceConfig.CustomDeduplicationField != "" {
			sequencesValueMap[sequenceConfig.CustomDeduplicationField] = append(sequencesValueMap[sequenceConfig.CustomDeduplicationField], agg.customFieldValue)
		}
		for _, behaviorField := range seqConfig.OnlineBehaviorTableFields {
			if handledFields[behaviorField] {
				continue
			}
			sequencesValueMap[behaviorField] = append(sequencesValueMap[behaviorField], agg.latestBehaviorFields[behaviorField])
		}
	}

	delimiter := sequenceConfig.SequenceDelimiter
	if delimiter == "" {
		delimiter = ";"
	}
	properties := make(map[string]interface{})
	for key, value := range sequencesValueMap {
		curSequenceSubName := seqConfig.OnlineSeqName + "__" + key
		properties[curSequenceSubName] = strings.Join(value, delimiter)
	}
	properties[seqConfig.OnlineSeqName] = strings.Join(sequencesValueMap[sequenceConfig.ItemIdField], delimiter)

	return properties
}

func combineBehaviorFeatures(offlineBehaviorInfo, onlineBehaviorInfo []map[string]interface{}, timestampField string) []map[string]interface{} {
	// combine offline and online features
	if len(offlineBehaviorInfo) > 0 {
		index := 0
		for index < len(onlineBehaviorInfo) {
			if utils.ToInt64(onlineBehaviorInfo[index][timestampField], 0) < utils.ToInt64(offlineBehaviorInfo[0][timestampField], 0) {
				break
			}
			index++
		}

		onlineBehaviorInfo = onlineBehaviorInfo[:index]
		onlineBehaviorInfo = append(onlineBehaviorInfo, offlineBehaviorInfo...)
	}
	return onlineBehaviorInfo
}

// ExtractVariables 从 expr 表达式字符串中解析并提取所有变量名。
func ExtractVariables(code string) ([]string, error) {
	tree, err := parser.Parse(code)
	if err != nil {
		return nil, fmt.Errorf("failed to parse expression: %w", err)
	}

	variables := make(map[string]struct{})
	walk(tree.Node, variables)

	var result []string
	for v := range variables {
		result = append(result, v)
	}

	sort.Strings(result)

	return result, nil
}

// walk 是一个递归函数，用于遍历 AST 并提取变量名
func walk(node ast.Node, variables map[string]struct{}) {
	if node == nil {
		return
	}

	switch n := node.(type) {
	case *ast.IdentifierNode:
		variables[n.Value] = struct{}{}

	case *ast.BinaryNode:
		walk(n.Left, variables)
		walk(n.Right, variables)

	case *ast.UnaryNode:
		walk(n.Node, variables)

	case *ast.MemberNode:
		walk(n.Node, variables)

	case *ast.CallNode:
		for _, arg := range n.Arguments {
			walk(arg, variables)
		}
		walk(n.Callee, variables)

	case *ast.ConditionalNode:
		walk(n.Cond, variables)
		walk(n.Exp1, variables)
		walk(n.Exp2, variables)

	case *ast.ArrayNode:
		for _, elem := range n.Nodes {
			walk(elem, variables)
		}

	case *ast.MapNode:
		for _, pair := range n.Pairs {
			walk(pair, variables)
		}

	case *ast.PairNode:
		walk(n.Key, variables)
		walk(n.Value, variables)

	case *ast.NilNode, *ast.IntegerNode, *ast.FloatNode, *ast.BoolNode, *ast.StringNode:
		// Do nothing

	default:
		log.Printf("unhandled node type: %T\n", n)
	}
}
