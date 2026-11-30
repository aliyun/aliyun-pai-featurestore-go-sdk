package domain

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/aliyun/aliyun-pai-featurestore-go-sdk/v2/api"
	"github.com/aliyun/aliyun-pai-featurestore-go-sdk/v2/constants"
	"github.com/aliyun/aliyun-pai-featurestore-go-sdk/v2/dao"
	"github.com/aliyun/aliyun-pai-featurestore-go-sdk/v2/utils"
)

type SequenceFeatureView struct {
	*api.FeatureView
	Project                  *Project
	FeatureEntity            *FeatureEntity
	userIdField              string
	behaviorFields           []string
	sequenceConfig           api.FeatureViewSeqConfig
	featureViewDao           dao.FeatureViewDao
	offline_2_online_seq_map map[string]string
	seqConfigsWithFilter     []*api.SeqConfig
	seqConfigsWithoutFilter  []*api.SeqConfig
}

func NewSequenceFeatureView(view *api.FeatureView, p *Project, entity *FeatureEntity) *SequenceFeatureView {
	sequenceFeatureView := &SequenceFeatureView{
		FeatureView:   view,
		Project:       p,
		FeatureEntity: entity,
	}
	for _, field := range view.Fields {
		if field.IsPrimaryKey {
			sequenceFeatureView.userIdField = field.Name
			break
		}
	}

	err := json.Unmarshal([]byte(view.Config), &sequenceFeatureView.sequenceConfig)
	if err != nil {
		panic("sequence featureview config unmarshal failed")
	}

	if sequenceFeatureView.sequenceConfig.RegistrationMode == "" {
		sequenceFeatureView.sequenceConfig.RegistrationMode = constants.Seq_Registration_Mode_Full_Sequence
	}

	sequenceFeatureView.offline_2_online_seq_map = make(map[string]string, len(sequenceFeatureView.sequenceConfig.SeqConfig))
	for _, field := range view.Fields {
		if field.IsPartition {
			continue
		} else {
			sequenceFeatureView.behaviorFields = append(sequenceFeatureView.behaviorFields, field.Name)
		}
	}
	if sequenceFeatureView.sequenceConfig.RegistrationMode == constants.Seq_Registration_Mode_Full_Sequence {
		for _, seqConfig := range sequenceFeatureView.sequenceConfig.SeqConfig {
			sequenceFeatureView.offline_2_online_seq_map[seqConfig.OfflineSeqName] = seqConfig.OnlineSeqName
		}

		seen := make(map[string]bool)
		nameSeqConfigsMap := make(map[string]*api.SeqConfig)
		var uniqueSeqConfigs []*api.SeqConfig
		for _, seqConfig := range sequenceFeatureView.sequenceConfig.SeqConfig {
			if !seen[seqConfig.OnlineSeqName] {
				nameSeqConfigsMap[seqConfig.OnlineSeqName] = seqConfig
				seen[seqConfig.OnlineSeqName] = true
			} else if len(seqConfig.OnlineBehaviorTableFields) > 0 {
				nameSeqConfigsMap[seqConfig.OnlineSeqName].OnlineBehaviorTableFields = append(nameSeqConfigsMap[seqConfig.OnlineSeqName].OnlineBehaviorTableFields, seqConfig.OnlineBehaviorTableFields...)
			}
		}
		for _, seqConfig := range nameSeqConfigsMap {
			uniqueBehaviorFields := make(map[string]bool)
			var deduplicatedFields []string

			for _, field := range seqConfig.OnlineBehaviorTableFields {
				if !uniqueBehaviorFields[field] {
					uniqueBehaviorFields[field] = true
					deduplicatedFields = append(deduplicatedFields, field)
				}
			}
			seqConfig.OnlineBehaviorTableFields = deduplicatedFields
			uniqueSeqConfigs = append(uniqueSeqConfigs, seqConfig)
		}
		sequenceFeatureView.sequenceConfig.SeqConfig = uniqueSeqConfigs
	}

	// 过滤字段按名称排序去重后的下标即为 filter_index，未配置过滤字段为 -1
	filterFieldSet := make(map[string]struct{})
	for _, sc := range sequenceFeatureView.sequenceConfig.SeqConfig {
		if sc.FilterField != "" {
			filterFieldSet[sc.FilterField] = struct{}{}
			sequenceFeatureView.seqConfigsWithFilter = append(sequenceFeatureView.seqConfigsWithFilter, sc)
		} else {
			sequenceFeatureView.seqConfigsWithoutFilter = append(sequenceFeatureView.seqConfigsWithoutFilter, sc)
		}
	}
	sortedFilterFields := slices.Sorted(maps.Keys(filterFieldSet))
	for _, sc := range sequenceFeatureView.sequenceConfig.SeqConfig {
		sc.FilterIndex = slices.Index(sortedFilterFields, sc.FilterField)
	}

	requiredElements1 := []string{"user_id", "item_id", "event"}
	requiredElements2 := []string{"user_id", "item_id", "event", "timestamp"}
	if len(sequenceFeatureView.sequenceConfig.DeduplicationMethod) == len(requiredElements1) {
		for i, v := range sequenceFeatureView.sequenceConfig.DeduplicationMethod {
			if v != requiredElements1[i] {
				panic("deduplication_method invalid")
			}
		}
		// Method 3: 3-field + custom field
		if sequenceFeatureView.sequenceConfig.CustomDeduplicationField != "" {
			sequenceFeatureView.sequenceConfig.DeduplicationMethodNum = 3
		} else {
			// Method 1: 3-field only
			sequenceFeatureView.sequenceConfig.DeduplicationMethodNum = 1
		}
	} else if len(sequenceFeatureView.sequenceConfig.DeduplicationMethod) == len(requiredElements2) {
		for i, v := range sequenceFeatureView.sequenceConfig.DeduplicationMethod {
			if v != requiredElements2[i] {
				panic("deduplication_method invalid")
			}
		}
		sequenceFeatureView.sequenceConfig.DeduplicationMethodNum = 2
	} else {
		panic("deduplication_method invalid")
	}

	daoConfig := dao.DaoConfig{
		DatasourceType:  p.OnlineDatasourceType,
		PrimaryKeyField: sequenceFeatureView.userIdField,
	}

	if view.WriteToFeatureDB || p.OnlineDatasourceType == constants.Datasource_Type_FeatureDB {
		daoConfig.DatasourceType = constants.Datasource_Type_FeatureDB
		daoConfig.FeatureDBDatabaseName = p.InstanceId
		daoConfig.FeatureDBSchemaName = p.ProjectName
		if sequenceFeatureView.sequenceConfig.ReferencedFeatureViewId == 0 {
			daoConfig.FeatureDBTableName = sequenceFeatureView.Name
		} else {
			daoConfig.FeatureDBTableName = sequenceFeatureView.sequenceConfig.ReferencedFeatureViewName
		}
		daoConfig.FeatureDBSignature = p.Signature

		fieldTypeMap := make(map[string]constants.FSType, len(view.Fields))
		for _, field := range view.Fields {
			if field.IsPartition {
				continue
			} else {
				fieldTypeMap[field.Name] = field.Type
			}
		}
		daoConfig.FieldTypeMap = fieldTypeMap
		daoConfig.Fields = sequenceFeatureView.behaviorFields
	} else {
		if sequenceFeatureView.sequenceConfig.ReferencedFeatureViewId == 0 {
			switch p.OnlineDatasourceType {
			case constants.Datasource_Type_Hologres:
				daoConfig.HologresName = p.OnlineStore.GetDatasourceName()
				daoConfig.HologresOfflineTableName = p.OnlineStore.GetSeqOfflineTableName(sequenceFeatureView)
				daoConfig.HologresOnlineTableName = p.OnlineStore.GetSeqOnlineTableName(sequenceFeatureView)
			case constants.Datasource_Type_TableStore:
				daoConfig.TableStoreName = p.OnlineStore.GetDatasourceName()
				daoConfig.TableStoreOfflineTableName = p.OnlineStore.GetSeqOfflineTableName(sequenceFeatureView)
				daoConfig.TableStoreOnlineTableName = p.OnlineStore.GetSeqOnlineTableName(sequenceFeatureView)

			case constants.Datasource_Type_IGraph:
				daoConfig.SaveOriginalField = true
				daoConfig.IGraphName = p.OnlineStore.GetDatasourceName()
				daoConfig.GroupName = p.ProjectName
				daoConfig.IgraphEdgeName = p.OnlineStore.GetSeqOnlineTableName(sequenceFeatureView)

				fieldTypeMap := make(map[string]constants.FSType, len(view.Fields))
				for _, field := range view.Fields {
					if field.IsPartition {
						continue
					} else {
						fieldTypeMap[field.Name] = field.Type
					}
				}
				daoConfig.FieldTypeMap = fieldTypeMap

			default:

			}
		} else {
			referencedFeatureView := p.GetFeatureView(sequenceFeatureView.sequenceConfig.ReferencedFeatureViewName)
			if referencedFeatureView == nil {
				panic(fmt.Sprintf("referenced feature view :%s not found", sequenceFeatureView.sequenceConfig.ReferencedFeatureViewName))
			}
			if referencedFeatureView.GetType() != constants.Feature_View_Type_Sequence {
				panic(fmt.Sprintf("referenced feature view :%s is not sequence feature view", sequenceFeatureView.sequenceConfig.ReferencedFeatureViewName))
			}
			referencedSeqFeatureView := referencedFeatureView.(*SequenceFeatureView)
			switch p.OnlineDatasourceType {
			case constants.Datasource_Type_Hologres:
				daoConfig.HologresName = p.OnlineStore.GetDatasourceName()
				daoConfig.HologresOfflineTableName = p.OnlineStore.GetSeqOfflineTableName(referencedSeqFeatureView)
				daoConfig.HologresOnlineTableName = p.OnlineStore.GetSeqOnlineTableName(referencedSeqFeatureView)
			case constants.Datasource_Type_TableStore:
				daoConfig.TableStoreName = p.OnlineStore.GetDatasourceName()
				daoConfig.TableStoreOfflineTableName = p.OnlineStore.GetSeqOfflineTableName(referencedSeqFeatureView)
				daoConfig.TableStoreOnlineTableName = p.OnlineStore.GetSeqOnlineTableName(referencedSeqFeatureView)

			case constants.Datasource_Type_IGraph:
				daoConfig.SaveOriginalField = true
				daoConfig.IGraphName = p.OnlineStore.GetDatasourceName()
				daoConfig.GroupName = p.ProjectName
				daoConfig.IgraphEdgeName = p.OnlineStore.GetSeqOnlineTableName(referencedSeqFeatureView)

				fieldTypeMap := make(map[string]constants.FSType, len(view.Fields))
				for _, field := range view.Fields {
					if field.IsPartition {
						continue
					} else {
						fieldTypeMap[field.Name] = field.Type
					}
				}
				daoConfig.FieldTypeMap = fieldTypeMap

			default:

			}
		}
	}

	featureViewDao := dao.NewFeatureViewDao(daoConfig)
	sequenceFeatureView.featureViewDao = featureViewDao

	return sequenceFeatureView
}

func (f *SequenceFeatureView) GetOnlineFeatures(joinIds []interface{}, features []string, alias map[string]string) ([]map[string]interface{}, error) {
	return f.GetOnlineFeaturesWithOptions(joinIds, features, alias, FeatureViewOptions{})
}

func (f *SequenceFeatureView) GetOnlineFeaturesWithContext(ctx context.Context, joinIds []interface{}, features []string, alias map[string]string) ([]map[string]interface{}, error) {
	return f.GetOnlineFeaturesWithOptions(joinIds, features, alias, FeatureViewOptions{Ctx: ctx})
}

func (f *SequenceFeatureView) getOnlineFeaturesWithCount(joinIds []interface{}, features []string, alias map[string]string, count int) ([]map[string]interface{}, error) {
	return f.GetOnlineFeaturesWithOptions(joinIds, features, alias, FeatureViewOptions{})
}

func (f *SequenceFeatureView) getOnlineFeaturesWithCountWithContext(ctx context.Context, joinIds []interface{}, features []string, alias map[string]string, count int) ([]map[string]interface{}, error) {
	return f.GetOnlineFeaturesWithOptions(joinIds, features, alias, FeatureViewOptions{Ctx: ctx})
}

func (f *SequenceFeatureView) GetOnlineFeaturesWithOptions(joinIds []interface{}, features []string, alias map[string]string, opts FeatureViewOptions) ([]map[string]interface{}, error) {
	ctx := opts.Ctx
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if f.sequenceConfig.RegistrationMode == constants.Seq_Registration_Mode_Only_Behavior {
		return nil, errors.New("only full_sequence registration mode supports GetOnlineFeatures, please use GetBehaviorFeatures")
	}
	sequenceConfig := f.sequenceConfig
	sequenceConfig.SequenceDelimiter = opts.SequenceDelimiter
	if opts.DlrmHSTU && sequenceConfig.DeduplicationMethodNum == 3 {
		sequenceConfig.DlrmHSTU = true
	}
	onlineConfig := []*api.SeqConfig{}
	var warmUpConfig []*api.SeqConfig
	seenFields := make(map[string]bool)

	for _, feature := range features {
		if feature == "*" {
			if opts.HardSearch {
				onlineConfig, warmUpConfig = f.seqConfigsWithoutFilter, f.seqConfigsWithFilter
			} else {
				onlineConfig = sequenceConfig.SeqConfig
			}
			break
		} else {
			found := false
			for _, seqConfig := range sequenceConfig.SeqConfig {
				if seqConfig.OnlineSeqName == feature {
					found = true
					if !seenFields[feature] {
						if opts.HardSearch && seqConfig.FilterField != "" {
							warmUpConfig = append(warmUpConfig, seqConfig)
						} else {
							onlineConfig = append(onlineConfig, seqConfig)
						}
						seenFields[feature] = true
					}
					break
				}
			}
			if !found {
				return nil, fmt.Errorf("sequence feature name :%s not found in feature view config", feature)
			}
		}
	}

	if len(warmUpConfig) > 0 {
		if !f.GetIsWriteToFeatureDB() {
			return nil, errors.New("HardSearch is only supported by FeatureDB-backed sequence feature views")
		}
		f.featureViewDao.WarmUpUserSequenceFeature(joinIds, warmUpConfig)
	}

	sequenceFeatureResults, err := f.featureViewDao.GetUserSequenceFeatureWithContext(ctx, joinIds, f.userIdField, sequenceConfig, onlineConfig)
	if err != nil {
		return nil, err
	}

	if f.userIdField != f.FeatureEntity.FeatureEntityJoinid {
		for _, sequencefeatureMap := range sequenceFeatureResults {
			sequencefeatureMap[f.FeatureEntity.FeatureEntityJoinid] = sequencefeatureMap[f.userIdField]
			// delete(sequencefeatureMap, f.userIdField)
		}
	}

	return sequenceFeatureResults, err
}

func (f *SequenceFeatureView) GetOnlineAggregatedFeatures(joinIds []interface{}, features []string, alias map[string]string) (map[string]interface{}, error) {
	return f.GetOnlineAggregatedFeaturesWithOptions(joinIds, features, alias, FeatureViewOptions{})
}

func (f *SequenceFeatureView) GetOnlineAggregatedFeaturesWithContext(ctx context.Context, joinIds []interface{}, features []string, alias map[string]string) (map[string]interface{}, error) {
	return f.GetOnlineAggregatedFeaturesWithOptions(joinIds, features, alias, FeatureViewOptions{Ctx: ctx})
}

func (f *SequenceFeatureView) GetOnlineAggregatedFeaturesWithOptions(joinIds []interface{}, features []string, alias map[string]string, opts FeatureViewOptions) (map[string]interface{}, error) {
	ctx := opts.Ctx
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if opts.DlrmHSTU {
		return nil, errors.New("DlrmHSTU is not supported for aggregated sequence reads, please use GetOnlineFeaturesWithOptions")
	}

	if f.sequenceConfig.RegistrationMode == constants.Seq_Registration_Mode_Only_Behavior {
		return nil, errors.New("only full_sequence registration mode supports GetOnlineFeatures, please use GetBehaviorFeatures")
	}
	sequenceConfig := f.sequenceConfig
	sequenceConfig.SequenceDelimiter = opts.SequenceDelimiter
	onlineConfig := []*api.SeqConfig{}
	seenFields := make(map[string]bool)

	for _, feature := range features {
		if feature == "*" {
			onlineConfig = sequenceConfig.SeqConfig
			break
		} else {
			found := false
			for _, seqConfig := range sequenceConfig.SeqConfig {
				if seqConfig.OnlineSeqName == feature {
					found = true
					if !seenFields[feature] {
						onlineConfig = append(onlineConfig, seqConfig)
						seenFields[feature] = true
					}
					break
				}
			}
			if !found {
				return nil, fmt.Errorf("sequence feature name :%s not found in feature view config", feature)
			}
		}
	}

	sequenceFeatureResults, err := f.featureViewDao.GetUserAggregatedSequenceFeatureWithContext(ctx, joinIds, f.userIdField, sequenceConfig, onlineConfig)

	return sequenceFeatureResults, err
}

func (f *SequenceFeatureView) GetBehaviorFeatures(userIds []interface{}, events []interface{}, features []string) ([]map[string]interface{}, error) {
	return f.GetBehaviorFeaturesWithContext(context.Background(), userIds, events, features)
}

func (f *SequenceFeatureView) GetBehaviorFeaturesWithContext(ctx context.Context, userIds []interface{}, events []interface{}, features []string) ([]map[string]interface{}, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var selectFields []string
	seenFields := make(map[string]bool)

	for _, feature := range features {
		if feature == "*" {
			selectFields = append(selectFields, f.behaviorFields...)
			break
		} else {
			if seenFields[feature] {
				continue
			}
			found := false
			for _, field := range f.behaviorFields {
				if field == feature {
					found = true
					break
				}
			}
			if !found {
				return nil, fmt.Errorf("behavior feature name :%s not found in feature view config", feature)
			}

			selectFields = append(selectFields, feature)
			seenFields[feature] = true
		}
	}

	if len(events) == 0 && f.sequenceConfig.RegistrationMode == constants.Seq_Registration_Mode_Full_Sequence {
		eventMap := make(map[string]struct{})
		for _, seqConfig := range f.sequenceConfig.SeqConfig {
			if _, exist := eventMap[seqConfig.SeqEvent]; !exist {
				eventMap[seqConfig.SeqEvent] = struct{}{}
				events = append(events, seqConfig.SeqEvent)
			}
		}
	}

	behaviorFeatureResult, err := f.featureViewDao.GetUserBehaviorFeatureWithContext(ctx, userIds, events, selectFields, f.sequenceConfig)
	if err != nil {
		return nil, err
	}

	if f.userIdField != f.FeatureEntity.FeatureEntityJoinid {
		for _, behaviorFeatureMap := range behaviorFeatureResult {
			behaviorFeatureMap[f.FeatureEntity.FeatureEntityJoinid] = behaviorFeatureMap[f.userIdField]
			// delete(behaviorFeatureMap, f.userIdField)
		}
	}

	return behaviorFeatureResult, err
}

func (f *SequenceFeatureView) GetName() string {
	return f.Name
}

func (f *SequenceFeatureView) GetFeatureEntityName() string {
	return f.FeatureEntityName
}

func (f *SequenceFeatureView) GetType() string {
	return f.Type
}

// GetSequenceConfig returns the parsed sequence metadata with derived filter indexes.
func (f *SequenceFeatureView) GetSequenceConfig() api.FeatureViewSeqConfig {
	return f.sequenceConfig
}

func (f *SequenceFeatureView) Offline2Online(input string) string {
	if f.sequenceConfig.RegistrationMode == constants.Seq_Registration_Mode_Only_Behavior {
		return input
	}
	return f.offline_2_online_seq_map[input]
}

func (f *SequenceFeatureView) GetFields() []api.FeatureViewFields {
	fields := make([]api.FeatureViewFields, len(f.Fields))
	for i, field := range f.Fields {
		if field != nil {
			fields[i] = *field
		}
	}
	return fields
}

func (f *SequenceFeatureView) GetIsWriteToFeatureDB() bool {
	return f.WriteToFeatureDB || f.Project.OnlineDatasourceType == constants.Datasource_Type_FeatureDB
}

func (f *SequenceFeatureView) GetTTL() int {
	return f.Ttl
}

func (f *SequenceFeatureView) RowCount(string) int {
	return 0
}
func (f *SequenceFeatureView) RowCountIds(string) ([]string, int, error) {
	return nil, 0, nil
}

// ScanAndIterateData implements FeatureView.
func (f *SequenceFeatureView) ScanAndIterateData(filter string, ch chan<- string) ([]string, error) {
	return nil, errors.New("unimplemented")
}

// WriteFeaturesWithInsertMode preserves the legacy signature. Sequence
// feature views are always written in full-row mode, so the insertMode
// argument is intentionally ignored to keep parity with master.
func (f *SequenceFeatureView) WriteFeaturesWithInsertMode(data []map[string]interface{}, insertMode string) {
	f.featureViewDao.WriteFeatures(data)
}

func (f *SequenceFeatureView) WriteFlush() {
	f.featureViewDao.WriteFlush()
}

// Close releases resources held by the underlying DAO, such as the
// FeatureDB background async-write goroutine.
func (f *SequenceFeatureView) Close() {
	f.featureViewDao.Close()
}

// WriteFeatures persists sequence rows through the underlying DAO.
//
// Sequence feature views are KKV-shaped on FeatureDB, so the synchronous
// /write_direct endpoint (which targets KV tables only) is not supported;
// passing WithDirect returns an error early without sending the request.
// Sequence rows are always written in full-row mode, so WithInsertMode is
// ignored.
func (f *SequenceFeatureView) WriteFeatures(data []map[string]interface{}, opts ...WriteOption) error {
	o := resolveWriteOptions(opts)
	if o.Direct {
		return errors.New("WithDirect is not supported by sequence feature views; /write_direct only accepts KV tables")
	}

	sequenceFeatureViewConfig := api.FeatureViewSeqConfig{}
	err := json.Unmarshal([]byte(f.Config), &sequenceFeatureViewConfig)
	if err != nil {
		return err
	}

	itemIdField := sequenceFeatureViewConfig.ItemIdField
	eventField := sequenceFeatureViewConfig.EventField
	timestampField := sequenceFeatureViewConfig.TimestampField
	playTimeField := sequenceFeatureViewConfig.PlayTimeField

	if data == nil || len(data) == 0 {
		return nil
	}

	for i, featureMap := range data {
		itemIdValue, exists := featureMap[itemIdField]
		if !exists || itemIdValue == nil || fmt.Sprintf("%v", itemIdValue) == "" {
			return fmt.Errorf("field '%s' must not be null or empty for record at index %d", itemIdField, i)
		}
		eventValue, exists := featureMap[eventField]
		if !exists || eventValue == nil || fmt.Sprintf("%v", eventValue) == "" {
			return fmt.Errorf("field '%s' must not be null or empty for record at index %d", eventField, i)
		}
		timestampValue, exists := featureMap[timestampField]
		if !exists || timestampValue == nil {
			return fmt.Errorf("field '%s' must not be null for record at index %d", timestampField, i)
		}
		if utils.ToInt64(timestampValue, -1) == 0 {
			return fmt.Errorf("field '%s' must not be null for record at index %d", timestampField, i)
		}

		if playTimeField != "" {
			playTimeValue, exists := featureMap[playTimeField]
			if !exists || playTimeValue == nil {
				return fmt.Errorf("field '%s' must not be null or empty for record at index %d", playTimeField, i)
			}
			_ = playTimeValue
		}

	}

	f.featureViewDao.WriteFeatures(data)
	return nil
}
