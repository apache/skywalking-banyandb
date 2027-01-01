# Protocol Documentation
<a name="top"></a>

## Table of Contents

- [banyandb/common/v1/trace.proto](#banyandb_common_v1_trace-proto)
    - [Span](#banyandb-common-v1-Span)
    - [Tag](#banyandb-common-v1-Tag)
    - [Trace](#banyandb-common-v1-Trace)
  
- [banyandb/model/v1/common.proto](#banyandb_model_v1_common-proto)
    - [FieldValue](#banyandb-model-v1-FieldValue)
    - [Float](#banyandb-model-v1-Float)
    - [Int](#banyandb-model-v1-Int)
    - [IntArray](#banyandb-model-v1-IntArray)
    - [Str](#banyandb-model-v1-Str)
    - [StrArray](#banyandb-model-v1-StrArray)
    - [TagFamilyForWrite](#banyandb-model-v1-TagFamilyForWrite)
    - [TagValue](#banyandb-model-v1-TagValue)
  
    - [AggregationFunction](#banyandb-model-v1-AggregationFunction)
  
- [banyandb/model/v1/write.proto](#banyandb_model_v1_write-proto)
    - [Status](#banyandb-model-v1-Status)
  
- [banyandb/model/v1/query.proto](#banyandb_model_v1_query-proto)
    - [Condition](#banyandb-model-v1-Condition)
    - [Condition.MatchOption](#banyandb-model-v1-Condition-MatchOption)
    - [Criteria](#banyandb-model-v1-Criteria)
    - [LogicalExpression](#banyandb-model-v1-LogicalExpression)
    - [QueryOrder](#banyandb-model-v1-QueryOrder)
    - [StreamDeduplicationWindow](#banyandb-model-v1-StreamDeduplicationWindow)
    - [StreamHeader](#banyandb-model-v1-StreamHeader)
    - [StreamHeader.GroupStatusesEntry](#banyandb-model-v1-StreamHeader-GroupStatusesEntry)
    - [StreamOptions](#banyandb-model-v1-StreamOptions)
    - [StreamProgress](#banyandb-model-v1-StreamProgress)
    - [StreamStats](#banyandb-model-v1-StreamStats)
    - [StreamTrailer](#banyandb-model-v1-StreamTrailer)
    - [Tag](#banyandb-model-v1-Tag)
    - [TagFamily](#banyandb-model-v1-TagFamily)
    - [TagProjection](#banyandb-model-v1-TagProjection)
    - [TagProjection.TagFamily](#banyandb-model-v1-TagProjection-TagFamily)
    - [TimeRange](#banyandb-model-v1-TimeRange)
  
    - [Condition.BinaryOp](#banyandb-model-v1-Condition-BinaryOp)
    - [Condition.MatchOption.Operator](#banyandb-model-v1-Condition-MatchOption-Operator)
    - [LogicalExpression.LogicalOp](#banyandb-model-v1-LogicalExpression-LogicalOp)
    - [Sort](#banyandb-model-v1-Sort)
    - [StreamCompletion](#banyandb-model-v1-StreamCompletion)
    - [StreamResultSemantics](#banyandb-model-v1-StreamResultSemantics)
  
- [banyandb/measure/v1/query.proto](#banyandb_measure_v1_query-proto)
    - [DataPoint](#banyandb-measure-v1-DataPoint)
    - [DataPoint.Field](#banyandb-measure-v1-DataPoint-Field)
    - [DataPointChunk](#banyandb-measure-v1-DataPointChunk)
    - [InternalDataPoint](#banyandb-measure-v1-InternalDataPoint)
    - [InternalQueryRequest](#banyandb-measure-v1-InternalQueryRequest)
    - [InternalQueryResponse](#banyandb-measure-v1-InternalQueryResponse)
    - [QueryRequest](#banyandb-measure-v1-QueryRequest)
    - [QueryRequest.Aggregation](#banyandb-measure-v1-QueryRequest-Aggregation)
    - [QueryRequest.FieldProjection](#banyandb-measure-v1-QueryRequest-FieldProjection)
    - [QueryRequest.GroupBy](#banyandb-measure-v1-QueryRequest-GroupBy)
    - [QueryRequest.GroupBy.TimeBucket](#banyandb-measure-v1-QueryRequest-GroupBy-TimeBucket)
    - [QueryRequest.GroupModRevisionsEntry](#banyandb-measure-v1-QueryRequest-GroupModRevisionsEntry)
    - [QueryRequest.Top](#banyandb-measure-v1-QueryRequest-Top)
    - [QueryResponse](#banyandb-measure-v1-QueryResponse)
    - [QueryResponse.GroupStatusesEntry](#banyandb-measure-v1-QueryResponse-GroupStatusesEntry)
    - [StreamQueryRequest](#banyandb-measure-v1-StreamQueryRequest)
    - [StreamQueryResponse](#banyandb-measure-v1-StreamQueryResponse)
  
- [banyandb/measure/v1/topn.proto](#banyandb_measure_v1_topn-proto)
    - [InternalTopNPartial](#banyandb-measure-v1-InternalTopNPartial)
    - [InternalTopNRequest](#banyandb-measure-v1-InternalTopNRequest)
    - [InternalTopNResponse](#banyandb-measure-v1-InternalTopNResponse)
    - [InternalTopNShard](#banyandb-measure-v1-InternalTopNShard)
    - [TopNList](#banyandb-measure-v1-TopNList)
    - [TopNList.Item](#banyandb-measure-v1-TopNList-Item)
    - [TopNRequest](#banyandb-measure-v1-TopNRequest)
    - [TopNResponse](#banyandb-measure-v1-TopNResponse)
  
- [banyandb/common/v1/common.proto](#banyandb_common_v1_common-proto)
    - [CloudStorage](#banyandb-common-v1-CloudStorage)
    - [Group](#banyandb-common-v1-Group)
    - [IntervalRule](#banyandb-common-v1-IntervalRule)
    - [LifecycleStage](#banyandb-common-v1-LifecycleStage)
    - [Metadata](#banyandb-common-v1-Metadata)
    - [Plugin](#banyandb-common-v1-Plugin)
    - [ResourceOpts](#banyandb-common-v1-ResourceOpts)
    - [SamplerPlugin](#banyandb-common-v1-SamplerPlugin)
    - [StageRule](#banyandb-common-v1-StageRule)
    - [TracePipelineConfig](#banyandb-common-v1-TracePipelineConfig)
  
    - [Catalog](#banyandb-common-v1-Catalog)
    - [IntervalRule.Unit](#banyandb-common-v1-IntervalRule-Unit)
    - [PipelineEvent](#banyandb-common-v1-PipelineEvent)
  
- [banyandb/property/v1/property.proto](#banyandb_property_v1_property-proto)
    - [Property](#banyandb-property-v1-Property)
  
- [banyandb/property/v1/rpc.proto](#banyandb_property_v1_rpc-proto)
    - [ApplyRequest](#banyandb-property-v1-ApplyRequest)
    - [ApplyResponse](#banyandb-property-v1-ApplyResponse)
    - [DeleteRequest](#banyandb-property-v1-DeleteRequest)
    - [DeleteResponse](#banyandb-property-v1-DeleteResponse)
    - [InternalDeleteRequest](#banyandb-property-v1-InternalDeleteRequest)
    - [InternalQueryResponse](#banyandb-property-v1-InternalQueryResponse)
    - [InternalRepairRequest](#banyandb-property-v1-InternalRepairRequest)
    - [InternalRepairResponse](#banyandb-property-v1-InternalRepairResponse)
    - [InternalUpdateRequest](#banyandb-property-v1-InternalUpdateRequest)
    - [QueryOrder](#banyandb-property-v1-QueryOrder)
    - [QueryRequest](#banyandb-property-v1-QueryRequest)
    - [QueryResponse](#banyandb-property-v1-QueryResponse)
  
    - [ApplyRequest.Strategy](#banyandb-property-v1-ApplyRequest-Strategy)
  
    - [PropertyService](#banyandb-property-v1-PropertyService)
  
- [banyandb/stream/v1/query.proto](#banyandb_stream_v1_query-proto)
    - [Element](#banyandb-stream-v1-Element)
    - [ElementChunk](#banyandb-stream-v1-ElementChunk)
    - [QueryRequest](#banyandb-stream-v1-QueryRequest)
    - [QueryRequest.GroupModRevisionsEntry](#banyandb-stream-v1-QueryRequest-GroupModRevisionsEntry)
    - [QueryResponse](#banyandb-stream-v1-QueryResponse)
    - [QueryResponse.GroupStatusesEntry](#banyandb-stream-v1-QueryResponse-GroupStatusesEntry)
    - [StreamQueryRequest](#banyandb-stream-v1-StreamQueryRequest)
    - [StreamQueryResponse](#banyandb-stream-v1-StreamQueryResponse)
  
- [banyandb/trace/v1/query.proto](#banyandb_trace_v1_query-proto)
    - [InternalQueryResponse](#banyandb-trace-v1-InternalQueryResponse)
    - [InternalTrace](#banyandb-trace-v1-InternalTrace)
    - [QueryRequest](#banyandb-trace-v1-QueryRequest)
    - [QueryRequest.GroupModRevisionsEntry](#banyandb-trace-v1-QueryRequest-GroupModRevisionsEntry)
    - [QueryResponse](#banyandb-trace-v1-QueryResponse)
    - [QueryResponse.GroupStatusesEntry](#banyandb-trace-v1-QueryResponse-GroupStatusesEntry)
    - [Span](#banyandb-trace-v1-Span)
    - [StreamQueryRequest](#banyandb-trace-v1-StreamQueryRequest)
    - [StreamQueryResponse](#banyandb-trace-v1-StreamQueryResponse)
    - [Trace](#banyandb-trace-v1-Trace)
    - [TraceChunk](#banyandb-trace-v1-TraceChunk)
  
- [banyandb/bydbql/v1/query.proto](#banyandb_bydbql_v1_query-proto)
    - [QueryRequest](#banyandb-bydbql-v1-QueryRequest)
    - [QueryResponse](#banyandb-bydbql-v1-QueryResponse)
    - [StreamQueryHeader](#banyandb-bydbql-v1-StreamQueryHeader)
    - [StreamQueryRequest](#banyandb-bydbql-v1-StreamQueryRequest)
    - [StreamQueryResponse](#banyandb-bydbql-v1-StreamQueryResponse)
  
    - [StreamQueryResultType](#banyandb-bydbql-v1-StreamQueryResultType)
  
- [banyandb/bydbql/v1/rpc.proto](#banyandb_bydbql_v1_rpc-proto)
    - [BydbQLService](#banyandb-bydbql-v1-BydbQLService)
  
- [banyandb/schema/v1/barrier.proto](#banyandb_schema_v1_barrier-proto)
    - [AwaitRevisionAppliedRequest](#banyandb-schema-v1-AwaitRevisionAppliedRequest)
    - [AwaitRevisionAppliedResponse](#banyandb-schema-v1-AwaitRevisionAppliedResponse)
    - [AwaitSchemaAppliedRequest](#banyandb-schema-v1-AwaitSchemaAppliedRequest)
    - [AwaitSchemaAppliedResponse](#banyandb-schema-v1-AwaitSchemaAppliedResponse)
    - [AwaitSchemaDeletedRequest](#banyandb-schema-v1-AwaitSchemaDeletedRequest)
    - [AwaitSchemaDeletedResponse](#banyandb-schema-v1-AwaitSchemaDeletedResponse)
    - [NodeLaggard](#banyandb-schema-v1-NodeLaggard)
    - [SchemaKey](#banyandb-schema-v1-SchemaKey)
  
    - [SchemaBarrierService](#banyandb-schema-v1-SchemaBarrierService)
  
- [banyandb/cluster/v1/node_schema_status.proto](#banyandb_cluster_v1_node_schema_status-proto)
    - [GetAbsentKeysRequest](#banyandb-cluster-v1-GetAbsentKeysRequest)
    - [GetAbsentKeysResponse](#banyandb-cluster-v1-GetAbsentKeysResponse)
    - [GetKeyRevisionsRequest](#banyandb-cluster-v1-GetKeyRevisionsRequest)
    - [GetKeyRevisionsResponse](#banyandb-cluster-v1-GetKeyRevisionsResponse)
    - [GetMaxRevisionRequest](#banyandb-cluster-v1-GetMaxRevisionRequest)
    - [GetMaxRevisionResponse](#banyandb-cluster-v1-GetMaxRevisionResponse)
    - [KeyRevision](#banyandb-cluster-v1-KeyRevision)
  
    - [NodeSchemaStatusService](#banyandb-cluster-v1-NodeSchemaStatusService)
  
- [banyandb/cluster/v1/rpc.proto](#banyandb_cluster_v1_rpc-proto)
    - [FileInfo](#banyandb-cluster-v1-FileInfo)
    - [HealthCheckRequest](#banyandb-cluster-v1-HealthCheckRequest)
    - [HealthCheckResponse](#banyandb-cluster-v1-HealthCheckResponse)
    - [PartInfo](#banyandb-cluster-v1-PartInfo)
    - [PartResult](#banyandb-cluster-v1-PartResult)
    - [ScanRequest](#banyandb-cluster-v1-ScanRequest)
    - [ScanResponse](#banyandb-cluster-v1-ScanResponse)
    - [SendRequest](#banyandb-cluster-v1-SendRequest)
    - [SendResponse](#banyandb-cluster-v1-SendResponse)
    - [SyncCompletion](#banyandb-cluster-v1-SyncCompletion)
    - [SyncMetadata](#banyandb-cluster-v1-SyncMetadata)
    - [SyncPartRequest](#banyandb-cluster-v1-SyncPartRequest)
    - [SyncPartResponse](#banyandb-cluster-v1-SyncPartResponse)
    - [SyncResult](#banyandb-cluster-v1-SyncResult)
    - [VersionCompatibility](#banyandb-cluster-v1-VersionCompatibility)
    - [VersionInfo](#banyandb-cluster-v1-VersionInfo)
  
    - [SyncStatus](#banyandb-cluster-v1-SyncStatus)
  
    - [ChunkedSyncService](#banyandb-cluster-v1-ChunkedSyncService)
    - [Service](#banyandb-cluster-v1-Service)
  
- [banyandb/common/v1/rpc.proto](#banyandb_common_v1_rpc-proto)
    - [APIVersion](#banyandb-common-v1-APIVersion)
    - [GetAPIVersionRequest](#banyandb-common-v1-GetAPIVersionRequest)
    - [GetAPIVersionResponse](#banyandb-common-v1-GetAPIVersionResponse)
  
    - [Service](#banyandb-common-v1-Service)
  
- [banyandb/database/v1/database.proto](#banyandb_database_v1_database-proto)
    - [Node](#banyandb-database-v1-Node)
    - [Node.LabelsEntry](#banyandb-database-v1-Node-LabelsEntry)
    - [Shard](#banyandb-database-v1-Shard)
  
    - [Role](#banyandb-database-v1-Role)
  
- [banyandb/database/v1/schema.proto](#banyandb_database_v1_schema-proto)
    - [Entity](#banyandb-database-v1-Entity)
    - [FieldSpec](#banyandb-database-v1-FieldSpec)
    - [IndexRule](#banyandb-database-v1-IndexRule)
    - [IndexRuleBinding](#banyandb-database-v1-IndexRuleBinding)
    - [Measure](#banyandb-database-v1-Measure)
    - [Property](#banyandb-database-v1-Property)
    - [ShardingKey](#banyandb-database-v1-ShardingKey)
    - [Stream](#banyandb-database-v1-Stream)
    - [Subject](#banyandb-database-v1-Subject)
    - [TagFamilySpec](#banyandb-database-v1-TagFamilySpec)
    - [TagSpec](#banyandb-database-v1-TagSpec)
    - [TopNAggregation](#banyandb-database-v1-TopNAggregation)
    - [Trace](#banyandb-database-v1-Trace)
    - [TraceTagSpec](#banyandb-database-v1-TraceTagSpec)
  
    - [CompressionMethod](#banyandb-database-v1-CompressionMethod)
    - [EncodingMethod](#banyandb-database-v1-EncodingMethod)
    - [FieldType](#banyandb-database-v1-FieldType)
    - [IndexRule.Type](#banyandb-database-v1-IndexRule-Type)
    - [TagType](#banyandb-database-v1-TagType)
  
- [banyandb/database/v1/rpc.proto](#banyandb_database_v1_rpc-proto)
    - [DataInfo](#banyandb-database-v1-DataInfo)
    - [GetClusterStateRequest](#banyandb-database-v1-GetClusterStateRequest)
    - [GetClusterStateResponse](#banyandb-database-v1-GetClusterStateResponse)
    - [GetClusterStateResponse.RouteTablesEntry](#banyandb-database-v1-GetClusterStateResponse-RouteTablesEntry)
    - [GetCurrentNodeRequest](#banyandb-database-v1-GetCurrentNodeRequest)
    - [GetCurrentNodeResponse](#banyandb-database-v1-GetCurrentNodeResponse)
    - [GroupDeletionTask](#banyandb-database-v1-GroupDeletionTask)
    - [GroupDeletionTask.DeletedCountsEntry](#banyandb-database-v1-GroupDeletionTask-DeletedCountsEntry)
    - [GroupDeletionTask.TotalCountsEntry](#banyandb-database-v1-GroupDeletionTask-TotalCountsEntry)
    - [GroupRegistryServiceCreateRequest](#banyandb-database-v1-GroupRegistryServiceCreateRequest)
    - [GroupRegistryServiceCreateResponse](#banyandb-database-v1-GroupRegistryServiceCreateResponse)
    - [GroupRegistryServiceDeleteRequest](#banyandb-database-v1-GroupRegistryServiceDeleteRequest)
    - [GroupRegistryServiceDeleteResponse](#banyandb-database-v1-GroupRegistryServiceDeleteResponse)
    - [GroupRegistryServiceExistRequest](#banyandb-database-v1-GroupRegistryServiceExistRequest)
    - [GroupRegistryServiceExistResponse](#banyandb-database-v1-GroupRegistryServiceExistResponse)
    - [GroupRegistryServiceGetRequest](#banyandb-database-v1-GroupRegistryServiceGetRequest)
    - [GroupRegistryServiceGetResponse](#banyandb-database-v1-GroupRegistryServiceGetResponse)
    - [GroupRegistryServiceInspectRequest](#banyandb-database-v1-GroupRegistryServiceInspectRequest)
    - [GroupRegistryServiceInspectResponse](#banyandb-database-v1-GroupRegistryServiceInspectResponse)
    - [GroupRegistryServiceListRequest](#banyandb-database-v1-GroupRegistryServiceListRequest)
    - [GroupRegistryServiceListResponse](#banyandb-database-v1-GroupRegistryServiceListResponse)
    - [GroupRegistryServiceQueryRequest](#banyandb-database-v1-GroupRegistryServiceQueryRequest)
    - [GroupRegistryServiceQueryResponse](#banyandb-database-v1-GroupRegistryServiceQueryResponse)
    - [GroupRegistryServiceUpdateRequest](#banyandb-database-v1-GroupRegistryServiceUpdateRequest)
    - [GroupRegistryServiceUpdateResponse](#banyandb-database-v1-GroupRegistryServiceUpdateResponse)
    - [IndexRuleBindingRegistryServiceCreateRequest](#banyandb-database-v1-IndexRuleBindingRegistryServiceCreateRequest)
    - [IndexRuleBindingRegistryServiceCreateResponse](#banyandb-database-v1-IndexRuleBindingRegistryServiceCreateResponse)
    - [IndexRuleBindingRegistryServiceDeleteRequest](#banyandb-database-v1-IndexRuleBindingRegistryServiceDeleteRequest)
    - [IndexRuleBindingRegistryServiceDeleteResponse](#banyandb-database-v1-IndexRuleBindingRegistryServiceDeleteResponse)
    - [IndexRuleBindingRegistryServiceExistRequest](#banyandb-database-v1-IndexRuleBindingRegistryServiceExistRequest)
    - [IndexRuleBindingRegistryServiceExistResponse](#banyandb-database-v1-IndexRuleBindingRegistryServiceExistResponse)
    - [IndexRuleBindingRegistryServiceGetRequest](#banyandb-database-v1-IndexRuleBindingRegistryServiceGetRequest)
    - [IndexRuleBindingRegistryServiceGetResponse](#banyandb-database-v1-IndexRuleBindingRegistryServiceGetResponse)
    - [IndexRuleBindingRegistryServiceListRequest](#banyandb-database-v1-IndexRuleBindingRegistryServiceListRequest)
    - [IndexRuleBindingRegistryServiceListResponse](#banyandb-database-v1-IndexRuleBindingRegistryServiceListResponse)
    - [IndexRuleBindingRegistryServiceUpdateRequest](#banyandb-database-v1-IndexRuleBindingRegistryServiceUpdateRequest)
    - [IndexRuleBindingRegistryServiceUpdateResponse](#banyandb-database-v1-IndexRuleBindingRegistryServiceUpdateResponse)
    - [IndexRuleRegistryServiceCreateRequest](#banyandb-database-v1-IndexRuleRegistryServiceCreateRequest)
    - [IndexRuleRegistryServiceCreateResponse](#banyandb-database-v1-IndexRuleRegistryServiceCreateResponse)
    - [IndexRuleRegistryServiceDeleteRequest](#banyandb-database-v1-IndexRuleRegistryServiceDeleteRequest)
    - [IndexRuleRegistryServiceDeleteResponse](#banyandb-database-v1-IndexRuleRegistryServiceDeleteResponse)
    - [IndexRuleRegistryServiceExistRequest](#banyandb-database-v1-IndexRuleRegistryServiceExistRequest)
    - [IndexRuleRegistryServiceExistResponse](#banyandb-database-v1-IndexRuleRegistryServiceExistResponse)
    - [IndexRuleRegistryServiceGetRequest](#banyandb-database-v1-IndexRuleRegistryServiceGetRequest)
    - [IndexRuleRegistryServiceGetResponse](#banyandb-database-v1-IndexRuleRegistryServiceGetResponse)
    - [IndexRuleRegistryServiceListRequest](#banyandb-database-v1-IndexRuleRegistryServiceListRequest)
    - [IndexRuleRegistryServiceListResponse](#banyandb-database-v1-IndexRuleRegistryServiceListResponse)
    - [IndexRuleRegistryServiceUpdateRequest](#banyandb-database-v1-IndexRuleRegistryServiceUpdateRequest)
    - [IndexRuleRegistryServiceUpdateResponse](#banyandb-database-v1-IndexRuleRegistryServiceUpdateResponse)
    - [InvertedIndexInfo](#banyandb-database-v1-InvertedIndexInfo)
    - [LiaisonInfo](#banyandb-database-v1-LiaisonInfo)
    - [MeasureRegistryServiceCreateRequest](#banyandb-database-v1-MeasureRegistryServiceCreateRequest)
    - [MeasureRegistryServiceCreateResponse](#banyandb-database-v1-MeasureRegistryServiceCreateResponse)
    - [MeasureRegistryServiceDeleteRequest](#banyandb-database-v1-MeasureRegistryServiceDeleteRequest)
    - [MeasureRegistryServiceDeleteResponse](#banyandb-database-v1-MeasureRegistryServiceDeleteResponse)
    - [MeasureRegistryServiceExistRequest](#banyandb-database-v1-MeasureRegistryServiceExistRequest)
    - [MeasureRegistryServiceExistResponse](#banyandb-database-v1-MeasureRegistryServiceExistResponse)
    - [MeasureRegistryServiceGetRequest](#banyandb-database-v1-MeasureRegistryServiceGetRequest)
    - [MeasureRegistryServiceGetResponse](#banyandb-database-v1-MeasureRegistryServiceGetResponse)
    - [MeasureRegistryServiceListRequest](#banyandb-database-v1-MeasureRegistryServiceListRequest)
    - [MeasureRegistryServiceListResponse](#banyandb-database-v1-MeasureRegistryServiceListResponse)
    - [MeasureRegistryServiceUpdateRequest](#banyandb-database-v1-MeasureRegistryServiceUpdateRequest)
    - [MeasureRegistryServiceUpdateResponse](#banyandb-database-v1-MeasureRegistryServiceUpdateResponse)
    - [ObjectSnapshot](#banyandb-database-v1-ObjectSnapshot)
    - [PropertyRegistryServiceCreateRequest](#banyandb-database-v1-PropertyRegistryServiceCreateRequest)
    - [PropertyRegistryServiceCreateResponse](#banyandb-database-v1-PropertyRegistryServiceCreateResponse)
    - [PropertyRegistryServiceDeleteRequest](#banyandb-database-v1-PropertyRegistryServiceDeleteRequest)
    - [PropertyRegistryServiceDeleteResponse](#banyandb-database-v1-PropertyRegistryServiceDeleteResponse)
    - [PropertyRegistryServiceExistRequest](#banyandb-database-v1-PropertyRegistryServiceExistRequest)
    - [PropertyRegistryServiceExistResponse](#banyandb-database-v1-PropertyRegistryServiceExistResponse)
    - [PropertyRegistryServiceGetRequest](#banyandb-database-v1-PropertyRegistryServiceGetRequest)
    - [PropertyRegistryServiceGetResponse](#banyandb-database-v1-PropertyRegistryServiceGetResponse)
    - [PropertyRegistryServiceListRequest](#banyandb-database-v1-PropertyRegistryServiceListRequest)
    - [PropertyRegistryServiceListResponse](#banyandb-database-v1-PropertyRegistryServiceListResponse)
    - [PropertyRegistryServiceUpdateRequest](#banyandb-database-v1-PropertyRegistryServiceUpdateRequest)
    - [PropertyRegistryServiceUpdateResponse](#banyandb-database-v1-PropertyRegistryServiceUpdateResponse)
    - [RouteTable](#banyandb-database-v1-RouteTable)
    - [SIDXInfo](#banyandb-database-v1-SIDXInfo)
    - [SchemaBody](#banyandb-database-v1-SchemaBody)
    - [SchemaInfo](#banyandb-database-v1-SchemaInfo)
    - [SchemaRuleTable](#banyandb-database-v1-SchemaRuleTable)
    - [SchemaSnapshotTrailer](#banyandb-database-v1-SchemaSnapshotTrailer)
    - [SegmentInfo](#banyandb-database-v1-SegmentInfo)
    - [SeriesIndexInfo](#banyandb-database-v1-SeriesIndexInfo)
    - [ShardInfo](#banyandb-database-v1-ShardInfo)
    - [Snapshot](#banyandb-database-v1-Snapshot)
    - [SnapshotRequest](#banyandb-database-v1-SnapshotRequest)
    - [SnapshotRequest.Group](#banyandb-database-v1-SnapshotRequest-Group)
    - [SnapshotResponse](#banyandb-database-v1-SnapshotResponse)
    - [StreamGroupSchemaStateRequest](#banyandb-database-v1-StreamGroupSchemaStateRequest)
    - [StreamGroupSchemaStateResponse](#banyandb-database-v1-StreamGroupSchemaStateResponse)
    - [StreamRegistryServiceCreateRequest](#banyandb-database-v1-StreamRegistryServiceCreateRequest)
    - [StreamRegistryServiceCreateResponse](#banyandb-database-v1-StreamRegistryServiceCreateResponse)
    - [StreamRegistryServiceDeleteRequest](#banyandb-database-v1-StreamRegistryServiceDeleteRequest)
    - [StreamRegistryServiceDeleteResponse](#banyandb-database-v1-StreamRegistryServiceDeleteResponse)
    - [StreamRegistryServiceExistRequest](#banyandb-database-v1-StreamRegistryServiceExistRequest)
    - [StreamRegistryServiceExistResponse](#banyandb-database-v1-StreamRegistryServiceExistResponse)
    - [StreamRegistryServiceGetRequest](#banyandb-database-v1-StreamRegistryServiceGetRequest)
    - [StreamRegistryServiceGetResponse](#banyandb-database-v1-StreamRegistryServiceGetResponse)
    - [StreamRegistryServiceListRequest](#banyandb-database-v1-StreamRegistryServiceListRequest)
    - [StreamRegistryServiceListResponse](#banyandb-database-v1-StreamRegistryServiceListResponse)
    - [StreamRegistryServiceUpdateRequest](#banyandb-database-v1-StreamRegistryServiceUpdateRequest)
    - [StreamRegistryServiceUpdateResponse](#banyandb-database-v1-StreamRegistryServiceUpdateResponse)
    - [TopNAggregationRegistryServiceCreateRequest](#banyandb-database-v1-TopNAggregationRegistryServiceCreateRequest)
    - [TopNAggregationRegistryServiceCreateResponse](#banyandb-database-v1-TopNAggregationRegistryServiceCreateResponse)
    - [TopNAggregationRegistryServiceDeleteRequest](#banyandb-database-v1-TopNAggregationRegistryServiceDeleteRequest)
    - [TopNAggregationRegistryServiceDeleteResponse](#banyandb-database-v1-TopNAggregationRegistryServiceDeleteResponse)
    - [TopNAggregationRegistryServiceExistRequest](#banyandb-database-v1-TopNAggregationRegistryServiceExistRequest)
    - [TopNAggregationRegistryServiceExistResponse](#banyandb-database-v1-TopNAggregationRegistryServiceExistResponse)
    - [TopNAggregationRegistryServiceGetRequest](#banyandb-database-v1-TopNAggregationRegistryServiceGetRequest)
    - [TopNAggregationRegistryServiceGetResponse](#banyandb-database-v1-TopNAggregationRegistryServiceGetResponse)
    - [TopNAggregationRegistryServiceListRequest](#banyandb-database-v1-TopNAggregationRegistryServiceListRequest)
    - [TopNAggregationRegistryServiceListResponse](#banyandb-database-v1-TopNAggregationRegistryServiceListResponse)
    - [TopNAggregationRegistryServiceUpdateRequest](#banyandb-database-v1-TopNAggregationRegistryServiceUpdateRequest)
    - [TopNAggregationRegistryServiceUpdateResponse](#banyandb-database-v1-TopNAggregationRegistryServiceUpdateResponse)
    - [TraceRegistryServiceCreateRequest](#banyandb-database-v1-TraceRegistryServiceCreateRequest)
    - [TraceRegistryServiceCreateResponse](#banyandb-database-v1-TraceRegistryServiceCreateResponse)
    - [TraceRegistryServiceDeleteRequest](#banyandb-database-v1-TraceRegistryServiceDeleteRequest)
    - [TraceRegistryServiceDeleteResponse](#banyandb-database-v1-TraceRegistryServiceDeleteResponse)
    - [TraceRegistryServiceExistRequest](#banyandb-database-v1-TraceRegistryServiceExistRequest)
    - [TraceRegistryServiceExistResponse](#banyandb-database-v1-TraceRegistryServiceExistResponse)
    - [TraceRegistryServiceGetRequest](#banyandb-database-v1-TraceRegistryServiceGetRequest)
    - [TraceRegistryServiceGetResponse](#banyandb-database-v1-TraceRegistryServiceGetResponse)
    - [TraceRegistryServiceListRequest](#banyandb-database-v1-TraceRegistryServiceListRequest)
    - [TraceRegistryServiceListResponse](#banyandb-database-v1-TraceRegistryServiceListResponse)
    - [TraceRegistryServiceUpdateRequest](#banyandb-database-v1-TraceRegistryServiceUpdateRequest)
    - [TraceRegistryServiceUpdateResponse](#banyandb-database-v1-TraceRegistryServiceUpdateResponse)
  
    - [GroupDeletionTask.Phase](#banyandb-database-v1-GroupDeletionTask-Phase)
  
    - [ClusterStateService](#banyandb-database-v1-ClusterStateService)
    - [GroupRegistryService](#banyandb-database-v1-GroupRegistryService)
    - [IndexRuleBindingRegistryService](#banyandb-database-v1-IndexRuleBindingRegistryService)
    - [IndexRuleRegistryService](#banyandb-database-v1-IndexRuleRegistryService)
    - [MeasureRegistryService](#banyandb-database-v1-MeasureRegistryService)
    - [NodeQueryService](#banyandb-database-v1-NodeQueryService)
    - [NodeSchemaStateService](#banyandb-database-v1-NodeSchemaStateService)
    - [PropertyRegistryService](#banyandb-database-v1-PropertyRegistryService)
    - [SnapshotService](#banyandb-database-v1-SnapshotService)
    - [StreamRegistryService](#banyandb-database-v1-StreamRegistryService)
    - [TopNAggregationRegistryService](#banyandb-database-v1-TopNAggregationRegistryService)
    - [TraceRegistryService](#banyandb-database-v1-TraceRegistryService)
  
- [banyandb/fodc/v1/rpc.proto](#banyandb_fodc_v1_rpc-proto)
    - [Call](#banyandb-fodc-v1-Call)
    - [CrashBreadcrumb](#banyandb-fodc-v1-CrashBreadcrumb)
    - [CrashBreadcrumb.FieldsEntry](#banyandb-fodc-v1-CrashBreadcrumb-FieldsEntry)
    - [CrashPanicRecord](#banyandb-fodc-v1-CrashPanicRecord)
    - [CrashPanicRecord.ProcessMetadataEntry](#banyandb-fodc-v1-CrashPanicRecord-ProcessMetadataEntry)
    - [FetchPressureProfile](#banyandb-fodc-v1-FetchPressureProfile)
    - [GroupLifecycleInfo](#banyandb-fodc-v1-GroupLifecycleInfo)
    - [InspectAllRequest](#banyandb-fodc-v1-InspectAllRequest)
    - [InspectAllResponse](#banyandb-fodc-v1-InspectAllResponse)
    - [LifecycleData](#banyandb-fodc-v1-LifecycleData)
    - [LifecycleReport](#banyandb-fodc-v1-LifecycleReport)
    - [ListComplete](#banyandb-fodc-v1-ListComplete)
    - [ListProfiles](#banyandb-fodc-v1-ListProfiles)
    - [Metric](#banyandb-fodc-v1-Metric)
    - [Metric.LabelsEntry](#banyandb-fodc-v1-Metric-LabelsEntry)
    - [NodeFingerprint](#banyandb-fodc-v1-NodeFingerprint)
    - [ObjectConsistency](#banyandb-fodc-v1-ObjectConsistency)
    - [PressureProfileChunk](#banyandb-fodc-v1-PressureProfileChunk)
    - [PressureProfileInfo](#banyandb-fodc-v1-PressureProfileInfo)
    - [PressureProfileRecord](#banyandb-fodc-v1-PressureProfileRecord)
    - [RegisterAgentRequest](#banyandb-fodc-v1-RegisterAgentRequest)
    - [RegisterAgentRequest.LabelsEntry](#banyandb-fodc-v1-RegisterAgentRequest-LabelsEntry)
    - [RegisterAgentResponse](#banyandb-fodc-v1-RegisterAgentResponse)
    - [SchemaConsistency](#banyandb-fodc-v1-SchemaConsistency)
    - [SchemaIssue](#banyandb-fodc-v1-SchemaIssue)
    - [SchemaObjectFingerprint](#banyandb-fodc-v1-SchemaObjectFingerprint)
    - [SchemaRegistryGroup](#banyandb-fodc-v1-SchemaRegistryGroup)
    - [StreamClusterTopologyRequest](#banyandb-fodc-v1-StreamClusterTopologyRequest)
    - [StreamClusterTopologyResponse](#banyandb-fodc-v1-StreamClusterTopologyResponse)
    - [StreamCrashDiagnosticsRequest](#banyandb-fodc-v1-StreamCrashDiagnosticsRequest)
    - [StreamCrashDiagnosticsResponse](#banyandb-fodc-v1-StreamCrashDiagnosticsResponse)
    - [StreamLifecycleRequest](#banyandb-fodc-v1-StreamLifecycleRequest)
    - [StreamLifecycleResponse](#banyandb-fodc-v1-StreamLifecycleResponse)
    - [StreamMetricsRequest](#banyandb-fodc-v1-StreamMetricsRequest)
    - [StreamMetricsResponse](#banyandb-fodc-v1-StreamMetricsResponse)
    - [StreamPressureProfilesRequest](#banyandb-fodc-v1-StreamPressureProfilesRequest)
    - [StreamPressureProfilesResponse](#banyandb-fodc-v1-StreamPressureProfilesResponse)
    - [StreamSchemaRegistryRequest](#banyandb-fodc-v1-StreamSchemaRegistryRequest)
    - [StreamSchemaRegistryResponse](#banyandb-fodc-v1-StreamSchemaRegistryResponse)
    - [Topology](#banyandb-fodc-v1-Topology)
  
    - [ConsistencyStatus](#banyandb-fodc-v1-ConsistencyStatus)
    - [MetricType](#banyandb-fodc-v1-MetricType)
    - [SchemaIssueType](#banyandb-fodc-v1-SchemaIssueType)
  
    - [FODCService](#banyandb-fodc-v1-FODCService)
    - [GroupLifecycleService](#banyandb-fodc-v1-GroupLifecycleService)
  
- [banyandb/measure/v1/write.proto](#banyandb_measure_v1_write-proto)
    - [DataPointSpec](#banyandb-measure-v1-DataPointSpec)
    - [DataPointValue](#banyandb-measure-v1-DataPointValue)
    - [InternalWriteRequest](#banyandb-measure-v1-InternalWriteRequest)
    - [TagFamilySpec](#banyandb-measure-v1-TagFamilySpec)
    - [WriteRequest](#banyandb-measure-v1-WriteRequest)
    - [WriteResponse](#banyandb-measure-v1-WriteResponse)
  
- [banyandb/measure/v1/rpc.proto](#banyandb_measure_v1_rpc-proto)
    - [DeleteExpiredSegmentsRequest](#banyandb-measure-v1-DeleteExpiredSegmentsRequest)
    - [DeleteExpiredSegmentsResponse](#banyandb-measure-v1-DeleteExpiredSegmentsResponse)
  
    - [MeasureService](#banyandb-measure-v1-MeasureService)
  
- [banyandb/pipeline/v1/trace_pipeline.proto](#banyandb_pipeline_v1_trace_pipeline-proto)
    - [TracePipelineRegistryServiceCreateRequest](#banyandb-pipeline-v1-TracePipelineRegistryServiceCreateRequest)
    - [TracePipelineRegistryServiceCreateResponse](#banyandb-pipeline-v1-TracePipelineRegistryServiceCreateResponse)
    - [TracePipelineRegistryServiceDeleteRequest](#banyandb-pipeline-v1-TracePipelineRegistryServiceDeleteRequest)
    - [TracePipelineRegistryServiceDeleteResponse](#banyandb-pipeline-v1-TracePipelineRegistryServiceDeleteResponse)
    - [TracePipelineRegistryServiceExistRequest](#banyandb-pipeline-v1-TracePipelineRegistryServiceExistRequest)
    - [TracePipelineRegistryServiceExistResponse](#banyandb-pipeline-v1-TracePipelineRegistryServiceExistResponse)
    - [TracePipelineRegistryServiceGetRequest](#banyandb-pipeline-v1-TracePipelineRegistryServiceGetRequest)
    - [TracePipelineRegistryServiceGetResponse](#banyandb-pipeline-v1-TracePipelineRegistryServiceGetResponse)
    - [TracePipelineRegistryServiceListRequest](#banyandb-pipeline-v1-TracePipelineRegistryServiceListRequest)
    - [TracePipelineRegistryServiceListResponse](#banyandb-pipeline-v1-TracePipelineRegistryServiceListResponse)
    - [TracePipelineRegistryServiceUpdateRequest](#banyandb-pipeline-v1-TracePipelineRegistryServiceUpdateRequest)
    - [TracePipelineRegistryServiceUpdateResponse](#banyandb-pipeline-v1-TracePipelineRegistryServiceUpdateResponse)
  
    - [TracePipelineRegistryService](#banyandb-pipeline-v1-TracePipelineRegistryService)
  
- [banyandb/property/v1/gossip.proto](#banyandb_property_v1_gossip-proto)
    - [PropagationContext](#banyandb-property-v1-PropagationContext)
    - [PropagationRequest](#banyandb-property-v1-PropagationRequest)
    - [PropagationResponse](#banyandb-property-v1-PropagationResponse)
    - [PropagationTraceContext](#banyandb-property-v1-PropagationTraceContext)
  
    - [GossipService](#banyandb-property-v1-GossipService)
  
- [banyandb/property/v1/repair.proto](#banyandb_property_v1_repair-proto)
    - [DifferTreeSummary](#banyandb-property-v1-DifferTreeSummary)
    - [PropertyMissing](#banyandb-property-v1-PropertyMissing)
    - [PropertySync](#banyandb-property-v1-PropertySync)
    - [PropertySyncWithFrom](#banyandb-property-v1-PropertySyncWithFrom)
    - [RepairRequest](#banyandb-property-v1-RepairRequest)
    - [RepairResponse](#banyandb-property-v1-RepairResponse)
    - [RootCompare](#banyandb-property-v1-RootCompare)
    - [TreeLeafNode](#banyandb-property-v1-TreeLeafNode)
    - [TreeRoot](#banyandb-property-v1-TreeRoot)
    - [TreeSlotSHA](#banyandb-property-v1-TreeSlotSHA)
    - [TreeSlots](#banyandb-property-v1-TreeSlots)
    - [WaitNextDifferData](#banyandb-property-v1-WaitNextDifferData)
  
    - [PropertySyncFromType](#banyandb-property-v1-PropertySyncFromType)
  
    - [RepairService](#banyandb-property-v1-RepairService)
  
- [banyandb/schema/v1/internal.proto](#banyandb_schema_v1_internal-proto)
    - [DeleteSchemaRequest](#banyandb-schema-v1-DeleteSchemaRequest)
    - [DeleteSchemaResponse](#banyandb-schema-v1-DeleteSchemaResponse)
    - [InsertSchemaRequest](#banyandb-schema-v1-InsertSchemaRequest)
    - [InsertSchemaResponse](#banyandb-schema-v1-InsertSchemaResponse)
    - [ListSchemasRequest](#banyandb-schema-v1-ListSchemasRequest)
    - [ListSchemasResponse](#banyandb-schema-v1-ListSchemasResponse)
    - [RepairSchemaRequest](#banyandb-schema-v1-RepairSchemaRequest)
    - [RepairSchemaResponse](#banyandb-schema-v1-RepairSchemaResponse)
    - [UpdateSchemaRequest](#banyandb-schema-v1-UpdateSchemaRequest)
    - [UpdateSchemaResponse](#banyandb-schema-v1-UpdateSchemaResponse)
    - [WatchSchemasRequest](#banyandb-schema-v1-WatchSchemasRequest)
    - [WatchSchemasResponse](#banyandb-schema-v1-WatchSchemasResponse)
  
    - [SchemaEventType](#banyandb-schema-v1-SchemaEventType)
  
    - [SchemaManagementService](#banyandb-schema-v1-SchemaManagementService)
    - [SchemaUpdateService](#banyandb-schema-v1-SchemaUpdateService)
  
- [banyandb/stream/v1/write.proto](#banyandb_stream_v1_write-proto)
    - [ElementValue](#banyandb-stream-v1-ElementValue)
    - [InternalWriteRequest](#banyandb-stream-v1-InternalWriteRequest)
    - [TagFamilySpec](#banyandb-stream-v1-TagFamilySpec)
    - [WriteRequest](#banyandb-stream-v1-WriteRequest)
    - [WriteResponse](#banyandb-stream-v1-WriteResponse)
  
- [banyandb/stream/v1/rpc.proto](#banyandb_stream_v1_rpc-proto)
    - [DeleteExpiredSegmentsRequest](#banyandb-stream-v1-DeleteExpiredSegmentsRequest)
    - [DeleteExpiredSegmentsResponse](#banyandb-stream-v1-DeleteExpiredSegmentsResponse)
  
    - [StreamService](#banyandb-stream-v1-StreamService)
  
- [banyandb/trace/v1/write.proto](#banyandb_trace_v1_write-proto)
    - [InternalWriteRequest](#banyandb-trace-v1-InternalWriteRequest)
    - [TagSpec](#banyandb-trace-v1-TagSpec)
    - [WriteRequest](#banyandb-trace-v1-WriteRequest)
    - [WriteResponse](#banyandb-trace-v1-WriteResponse)
  
- [banyandb/trace/v1/rpc.proto](#banyandb_trace_v1_rpc-proto)
    - [DeleteExpiredSegmentsRequest](#banyandb-trace-v1-DeleteExpiredSegmentsRequest)
    - [DeleteExpiredSegmentsResponse](#banyandb-trace-v1-DeleteExpiredSegmentsResponse)
  
    - [TraceService](#banyandb-trace-v1-TraceService)
  
- [banyandb/transfer/v1/common.proto](#banyandb_transfer_v1_common-proto)
    - [RateLimit](#banyandb-transfer-v1-RateLimit)
  
- [banyandb/transfer/v1/export.proto](#banyandb_transfer_v1_export-proto)
    - [Ack](#banyandb-transfer-v1-Ack)
    - [CreateSession](#banyandb-transfer-v1-CreateSession)
    - [DataChunk](#banyandb-transfer-v1-DataChunk)
    - [EntityTuple](#banyandb-transfer-v1-EntityTuple)
    - [ExportRequest](#banyandb-transfer-v1-ExportRequest)
    - [ExportRequest.Init](#banyandb-transfer-v1-ExportRequest-Init)
    - [ExportResponse](#banyandb-transfer-v1-ExportResponse)
    - [FileFinished](#banyandb-transfer-v1-FileFinished)
    - [FileFinished.RowCountsEntry](#banyandb-transfer-v1-FileFinished-RowCountsEntry)
    - [FileFinished.SchemaModRevisionsEntry](#banyandb-transfer-v1-FileFinished-SchemaModRevisionsEntry)
    - [FileStarted](#banyandb-transfer-v1-FileStarted)
    - [PartStat](#banyandb-transfer-v1-PartStat)
    - [PlanRequest](#banyandb-transfer-v1-PlanRequest)
    - [PlanResponse](#banyandb-transfer-v1-PlanResponse)
    - [PlanSummary](#banyandb-transfer-v1-PlanSummary)
    - [PropertyInventory](#banyandb-transfer-v1-PropertyInventory)
    - [PropertyShardStat](#banyandb-transfer-v1-PropertyShardStat)
    - [PropertyUnit](#banyandb-transfer-v1-PropertyUnit)
    - [ReadSession](#banyandb-transfer-v1-ReadSession)
    - [Ready](#banyandb-transfer-v1-Ready)
    - [SegmentInventory](#banyandb-transfer-v1-SegmentInventory)
    - [SegmentUnit](#banyandb-transfer-v1-SegmentUnit)
    - [Selection](#banyandb-transfer-v1-Selection)
    - [SelectionResult](#banyandb-transfer-v1-SelectionResult)
    - [Selector](#banyandb-transfer-v1-Selector)
    - [SessionCreated](#banyandb-transfer-v1-SessionCreated)
    - [SessionLease](#banyandb-transfer-v1-SessionLease)
    - [SessionsRequest](#banyandb-transfer-v1-SessionsRequest)
    - [SessionsResponse](#banyandb-transfer-v1-SessionsResponse)
    - [ShardStat](#banyandb-transfer-v1-ShardStat)
    - [SidxStat](#banyandb-transfer-v1-SidxStat)
    - [UnitFinished](#banyandb-transfer-v1-UnitFinished)
    - [UnitFrame](#banyandb-transfer-v1-UnitFrame)
    - [UnitInventory](#banyandb-transfer-v1-UnitInventory)
    - [UnitStarted](#banyandb-transfer-v1-UnitStarted)
  
    - [Compress](#banyandb-transfer-v1-Compress)
    - [Format](#banyandb-transfer-v1-Format)
    - [Limit](#banyandb-transfer-v1-Limit)
    - [SessionsRequest.Action](#banyandb-transfer-v1-SessionsRequest-Action)
  
    - [ExportService](#banyandb-transfer-v1-ExportService)
  
- [banyandb/transfer/v1/import.proto](#banyandb_transfer_v1_import-proto)
    - [ImportPartsRequest](#banyandb-transfer-v1-ImportPartsRequest)
    - [ImportPartsRequest.Chunk](#banyandb-transfer-v1-ImportPartsRequest-Chunk)
    - [ImportPartsRequest.Completion](#banyandb-transfer-v1-ImportPartsRequest-Completion)
    - [ImportPartsRequest.FileSlice](#banyandb-transfer-v1-ImportPartsRequest-FileSlice)
    - [ImportPartsRequest.Init](#banyandb-transfer-v1-ImportPartsRequest-Init)
    - [ImportPartsRequest.PartInfo](#banyandb-transfer-v1-ImportPartsRequest-PartInfo)
    - [ImportPartsResponse](#banyandb-transfer-v1-ImportPartsResponse)
    - [ImportPartsResponse.TargetResult](#banyandb-transfer-v1-ImportPartsResponse-TargetResult)
    - [ImportRowsRequest](#banyandb-transfer-v1-ImportRowsRequest)
    - [ImportRowsRequest.Init](#banyandb-transfer-v1-ImportRowsRequest-Init)
    - [ImportRowsRequest.MeasureRow](#banyandb-transfer-v1-ImportRowsRequest-MeasureRow)
    - [ImportRowsRequest.MeasureRows](#banyandb-transfer-v1-ImportRowsRequest-MeasureRows)
    - [ImportRowsRequest.PropertyRow](#banyandb-transfer-v1-ImportRowsRequest-PropertyRow)
    - [ImportRowsRequest.PropertyRows](#banyandb-transfer-v1-ImportRowsRequest-PropertyRows)
    - [ImportRowsRequest.RowBatch](#banyandb-transfer-v1-ImportRowsRequest-RowBatch)
    - [ImportRowsRequest.StreamRow](#banyandb-transfer-v1-ImportRowsRequest-StreamRow)
    - [ImportRowsRequest.StreamRows](#banyandb-transfer-v1-ImportRowsRequest-StreamRows)
    - [ImportRowsRequest.TraceRow](#banyandb-transfer-v1-ImportRowsRequest-TraceRow)
    - [ImportRowsRequest.TraceRows](#banyandb-transfer-v1-ImportRowsRequest-TraceRows)
    - [ImportRowsResponse](#banyandb-transfer-v1-ImportRowsResponse)
    - [ImportWrite](#banyandb-transfer-v1-ImportWrite)
    - [ImportWriteInit](#banyandb-transfer-v1-ImportWriteInit)
    - [TargetsRequest](#banyandb-transfer-v1-TargetsRequest)
    - [TargetsResponse](#banyandb-transfer-v1-TargetsResponse)
    - [TargetsResponse.Shard](#banyandb-transfer-v1-TargetsResponse-Shard)
  
    - [ImportPartsRequest.Kind](#banyandb-transfer-v1-ImportPartsRequest-Kind)
    - [ImportPartsResponse.FailureCause](#banyandb-transfer-v1-ImportPartsResponse-FailureCause)
  
    - [ImportService](#banyandb-transfer-v1-ImportService)
  
- [Scalar Value Types](#scalar-value-types)



<a name="banyandb_common_v1_trace-proto"></a>
<p align="right"><a href="#top">Top</a></p>

## banyandb/common/v1/trace.proto



<a name="banyandb-common-v1-Span"></a>

### Span
Span is the basic unit of a trace.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| start_time | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  | start_time is the start time of the span. |
| end_time | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  | end_time is the end time of the span. |
| error | [bool](#bool) |  | error indicates whether the span is an error span. |
| tags | [Tag](#banyandb-common-v1-Tag) | repeated | tags is a list of tags of the span. |
| message | [string](#string) |  | message is the message generated by the span. |
| children | [Span](#banyandb-common-v1-Span) | repeated | children is a list of child spans of the span. |
| duration | [int64](#int64) |  | duration is the duration of the span. |






<a name="banyandb-common-v1-Tag"></a>

### Tag
Tag is the key-value pair of a span.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| key | [string](#string) |  | key is the key of the tag. |
| value | [string](#string) |  | value is the value of the tag. |






<a name="banyandb-common-v1-Trace"></a>

### Trace
Trace is the top level message of a trace.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| trace_id | [string](#string) |  | trace_id is the unique identifier of the trace. |
| spans | [Span](#banyandb-common-v1-Span) | repeated | spans is a list of spans in the trace. |
| error | [bool](#bool) |  | error indicates whether the trace is an error trace. |





 

 

 

 



<a name="banyandb_model_v1_common-proto"></a>
<p align="right"><a href="#top">Top</a></p>

## banyandb/model/v1/common.proto



<a name="banyandb-model-v1-FieldValue"></a>

### FieldValue



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| null | [google.protobuf.NullValue](#google-protobuf-NullValue) |  |  |
| str | [Str](#banyandb-model-v1-Str) |  |  |
| int | [Int](#banyandb-model-v1-Int) |  |  |
| binary_data | [bytes](#bytes) |  |  |
| float | [Float](#banyandb-model-v1-Float) |  |  |






<a name="banyandb-model-v1-Float"></a>

### Float



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| value | [double](#double) |  |  |






<a name="banyandb-model-v1-Int"></a>

### Int



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| value | [int64](#int64) |  |  |






<a name="banyandb-model-v1-IntArray"></a>

### IntArray



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| value | [int64](#int64) | repeated |  |






<a name="banyandb-model-v1-Str"></a>

### Str



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| value | [string](#string) |  |  |






<a name="banyandb-model-v1-StrArray"></a>

### StrArray



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| value | [string](#string) | repeated |  |






<a name="banyandb-model-v1-TagFamilyForWrite"></a>

### TagFamilyForWrite



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| tags | [TagValue](#banyandb-model-v1-TagValue) | repeated |  |






<a name="banyandb-model-v1-TagValue"></a>

### TagValue



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| null | [google.protobuf.NullValue](#google-protobuf-NullValue) |  |  |
| str | [Str](#banyandb-model-v1-Str) |  |  |
| str_array | [StrArray](#banyandb-model-v1-StrArray) |  |  |
| int | [Int](#banyandb-model-v1-Int) |  |  |
| int_array | [IntArray](#banyandb-model-v1-IntArray) |  |  |
| binary_data | [bytes](#bytes) |  |  |
| timestamp | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  |  |





 


<a name="banyandb-model-v1-AggregationFunction"></a>

### AggregationFunction


| Name | Number | Description |
| ---- | ------ | ----------- |
| AGGREGATION_FUNCTION_UNSPECIFIED | 0 |  |
| AGGREGATION_FUNCTION_MEAN | 1 |  |
| AGGREGATION_FUNCTION_MAX | 2 |  |
| AGGREGATION_FUNCTION_MIN | 3 |  |
| AGGREGATION_FUNCTION_COUNT | 4 |  |
| AGGREGATION_FUNCTION_SUM | 5 |  |
| AGGREGATION_FUNCTION_COUNT_DISTINCT | 6 | COUNT_DISTINCT counts the distinct non-null values of the target. It is exact and bounded by the per-query memory budget. |


 

 

 



<a name="banyandb_model_v1_write-proto"></a>
<p align="right"><a href="#top">Top</a></p>

## banyandb/model/v1/write.proto


 


<a name="banyandb-model-v1-Status"></a>

### Status
Status is the response status for write

| Name | Number | Description |
| ---- | ------ | ----------- |
| STATUS_UNSPECIFIED | 0 |  |
| STATUS_SUCCEED | 1 |  |
| STATUS_INVALID_TIMESTAMP | 2 |  |
| STATUS_NOT_FOUND | 3 |  |
| STATUS_EXPIRED_SCHEMA | 4 |  |
| STATUS_INTERNAL_ERROR | 5 |  |
| STATUS_DISK_FULL | 6 |  |
| STATUS_VERSION_UNSUPPORTED | 7 | Client version not supported |
| STATUS_VERSION_DEPRECATED | 8 | Client version deprecated but still supported |
| STATUS_METADATA_REQUIRED | 9 | Metadata is required for the first request |
| STATUS_SCHEMA_NOT_APPLIED | 10 | Client&#39;s ModRevision is ahead of the server cache; the server waited and timed out. |
| STATUS_SERVER_BUSY | 11 | The data node is under memory pressure; the batch was not written. |
| STATUS_RESOURCE_EXHAUSTED | 12 | A query exceeded its memory allowance or the shared query pool. |
| STATUS_RATE_LIMITED | 13 | The data node&#39;s rate limit cannot admit the batch in time; the batch was not written and may be resent. |


 

 

 



<a name="banyandb_model_v1_query-proto"></a>
<p align="right"><a href="#top">Top</a></p>

## banyandb/model/v1/query.proto



<a name="banyandb-model-v1-Condition"></a>

### Condition
Condition consists of the query condition with a single binary operator to be imposed
For 1:1 BinaryOp, values in condition must be an array with length = 1,
while for 1:N BinaryOp, values can be an array with length &gt;= 1.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| name | [string](#string) |  |  |
| op | [Condition.BinaryOp](#banyandb-model-v1-Condition-BinaryOp) |  |  |
| value | [TagValue](#banyandb-model-v1-TagValue) |  |  |
| match_option | [Condition.MatchOption](#banyandb-model-v1-Condition-MatchOption) |  |  |






<a name="banyandb-model-v1-Condition-MatchOption"></a>

### Condition.MatchOption



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| analyzer | [string](#string) |  |  |
| operator | [Condition.MatchOption.Operator](#banyandb-model-v1-Condition-MatchOption-Operator) |  |  |






<a name="banyandb-model-v1-Criteria"></a>

### Criteria
tag_families are indexed.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| le | [LogicalExpression](#banyandb-model-v1-LogicalExpression) |  |  |
| condition | [Condition](#banyandb-model-v1-Condition) |  |  |






<a name="banyandb-model-v1-LogicalExpression"></a>

### LogicalExpression
LogicalExpression supports logical operation


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| op | [LogicalExpression.LogicalOp](#banyandb-model-v1-LogicalExpression-LogicalOp) |  | op is a logical operation |
| left | [Criteria](#banyandb-model-v1-Criteria) |  |  |
| right | [Criteria](#banyandb-model-v1-Criteria) |  |  |






<a name="banyandb-model-v1-QueryOrder"></a>

### QueryOrder
QueryOrder means a Sort operation to be done for a given index rule.
The index_rule_name refers to the name of a index rule bound to the subject.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| index_rule_name | [string](#string) |  |  |
| sort | [Sort](#banyandb-model-v1-Sort) |  |  |






<a name="banyandb-model-v1-StreamDeduplicationWindow"></a>

### StreamDeduplicationWindow
StreamDeduplicationWindow opts into bounded timestamp-distance deduplication.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| max_timestamp_distance_ns | [uint64](#uint64) |  | Inclusive timestamp distance from the first retained occurrence, in ns. Zero deduplicates only items at the same timestamp. Presence enables it. |






<a name="banyandb-model-v1-StreamHeader"></a>

### StreamHeader
StreamHeader is sent exactly once before any chunks or progress.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group_statuses | [StreamHeader.GroupStatusesEntry](#banyandb-model-v1-StreamHeader-GroupStatusesEntry) | repeated |  |
| short_circuit | [bool](#bool) |  |  |
| effective_options | [StreamOptions](#banyandb-model-v1-StreamOptions) |  | Nonzero effective row/byte settings, and the negotiated progress interval. |
| result_semantics | [StreamResultSemantics](#banyandb-model-v1-StreamResultSemantics) |  |  |
| effective_limit | [uint64](#uint64) |  | Resolved public result limit after API/language defaults, excluding offset. Zero means an explicitly empty result, never unlimited. |






<a name="banyandb-model-v1-StreamHeader-GroupStatusesEntry"></a>

### StreamHeader.GroupStatusesEntry



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| key | [string](#string) |  |  |
| value | [Status](#banyandb-model-v1-Status) |  |  |






<a name="banyandb-model-v1-StreamOptions"></a>

### StreamOptions
StreamOptions requests chunk sizing, liveness and optional stream deduplication.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| max_chunk_rows | [uint32](#uint32) |  | Zero selects the model default. Nonzero values are upper bounds. |
| max_chunk_bytes | [uint64](#uint64) |  | Target serialized StreamQueryResponse size for a chunk event, before gRPC framing/compression. A single oversized row may exceed this target. Zero selects 2 MiB. Control events are governed by server message limits. |
| progress_interval_ms | [uint32](#uint32) |  | Zero disables progress. Otherwise requests the minimum time between progress events when no chunk is being sent; the server may increase it. |
| stream_deduplication_window | [StreamDeduplicationWindow](#banyandb-model-v1-StreamDeduplicationWindow) |  | Stream-model timestamp order only; absence preserves exact query-wide dedup. The server accepts this distance exactly or rejects it; it never clamps it. |






<a name="banyandb-model-v1-StreamProgress"></a>

### StreamProgress
StreamProgress reports cumulative delivery, not a percentage of scan work.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| nodes_total | [uint32](#uint32) |  |  |
| nodes_done | [uint32](#uint32) |  | Nodes whose internal streams ended successfully; excludes early cancellation. |
| rows_sent | [uint64](#uint64) |  |  |
| bytes_sent | [uint64](#uint64) |  |  |






<a name="banyandb-model-v1-StreamStats"></a>

### StreamStats
StreamStats describes successfully sent chunk events at the liaison.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| rows | [uint64](#uint64) |  |  |
| chunks | [uint64](#uint64) |  |  |
| bytes | [uint64](#uint64) |  |  |
| nodes_queried | [uint32](#uint32) |  | Number of distinct data nodes with a successfully opened Scan stream. |
| duration_ms | [uint64](#uint64) |  | Elapsed time from handler entry to trailer creation, including admission. |






<a name="banyandb-model-v1-StreamTrailer"></a>

### StreamTrailer
StreamTrailer is the final application event on successful completion only.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| stats | [StreamStats](#banyandb-model-v1-StreamStats) |  |  |
| trace_query_result | [banyandb.common.v1.Trace](#banyandb-common-v1-Trace) |  | Present only when QueryRequest.trace is true. Early cancellation can leave data-node execution traces incomplete; this is diagnostic, not result data. |
| completion | [StreamCompletion](#banyandb-model-v1-StreamCompletion) |  |  |






<a name="banyandb-model-v1-Tag"></a>

### Tag
Pair is the building block of a record which is equivalent to a key-value pair.
In the context of Trace, it could be metadata of a trace such as service_name, service_instance, etc.
Besides, other tags are organized in key-value pair in the underlying storage layer.
One should notice that the values can be a multi-value.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| key | [string](#string) |  |  |
| value | [TagValue](#banyandb-model-v1-TagValue) |  |  |






<a name="banyandb-model-v1-TagFamily"></a>

### TagFamily



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| name | [string](#string) |  |  |
| tags | [Tag](#banyandb-model-v1-Tag) | repeated |  |






<a name="banyandb-model-v1-TagProjection"></a>

### TagProjection
TagProjection is used to select the names of keys to be returned.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| tag_families | [TagProjection.TagFamily](#banyandb-model-v1-TagProjection-TagFamily) | repeated |  |






<a name="banyandb-model-v1-TagProjection-TagFamily"></a>

### TagProjection.TagFamily



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| name | [string](#string) |  |  |
| tags | [string](#string) | repeated |  |






<a name="banyandb-model-v1-TimeRange"></a>

### TimeRange
TimeRange is a range query for uint64,
the range here follows left-inclusive and right-exclusive rule, i.e. [begin, end) if both edges exist


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| begin | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  |  |
| end | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  |  |





 


<a name="banyandb-model-v1-Condition-BinaryOp"></a>

### Condition.BinaryOp
BinaryOp specifies the operation imposed to the given query condition
For EQ, NE, LT, GT, LE and GE, only one operand should be given, i.e. one-to-one relationship.
HAVING and NOT_HAVING allow multi-value to be the operand such as array/vector, i.e. one-to-many relationship.
For example, &#34;keyA&#34; contains &#34;valueA&#34; **and** &#34;valueB&#34;
MATCH performances a full-text search if the tag is analyzed.
The string value applies to the same analyzer as the tag, but string array value does not.
Each item in a string array is seen as a token instead of a query expression.

| Name | Number | Description |
| ---- | ------ | ----------- |
| BINARY_OP_UNSPECIFIED | 0 |  |
| BINARY_OP_EQ | 1 |  |
| BINARY_OP_NE | 2 |  |
| BINARY_OP_LT | 3 |  |
| BINARY_OP_GT | 4 |  |
| BINARY_OP_LE | 5 |  |
| BINARY_OP_GE | 6 |  |
| BINARY_OP_HAVING | 7 |  |
| BINARY_OP_NOT_HAVING | 8 |  |
| BINARY_OP_IN | 9 |  |
| BINARY_OP_NOT_IN | 10 |  |
| BINARY_OP_MATCH | 11 |  |



<a name="banyandb-model-v1-Condition-MatchOption-Operator"></a>

### Condition.MatchOption.Operator


| Name | Number | Description |
| ---- | ------ | ----------- |
| OPERATOR_UNSPECIFIED | 0 |  |
| OPERATOR_AND | 1 |  |
| OPERATOR_OR | 2 |  |



<a name="banyandb-model-v1-LogicalExpression-LogicalOp"></a>

### LogicalExpression.LogicalOp


| Name | Number | Description |
| ---- | ------ | ----------- |
| LOGICAL_OP_UNSPECIFIED | 0 |  |
| LOGICAL_OP_AND | 1 |  |
| LOGICAL_OP_OR | 2 |  |



<a name="banyandb-model-v1-Sort"></a>

### Sort


| Name | Number | Description |
| ---- | ------ | ----------- |
| SORT_UNSPECIFIED | 0 |  |
| SORT_DESC | 1 |  |
| SORT_ASC | 2 |  |



<a name="banyandb-model-v1-StreamCompletion"></a>

### StreamCompletion
StreamCompletion describes successful completion of the requested result.

| Name | Number | Description |
| ---- | ------ | ----------- |
| STREAM_COMPLETION_UNSPECIFIED | 0 |  |
| STREAM_COMPLETION_EXHAUSTED | 1 | The plan exhausted the result before satisfying the effective public limit. |
| STREAM_COMPLETION_LIMIT_REACHED | 2 | The effective public limit was satisfied; unread upstream work may remain. |
| STREAM_COMPLETION_SHORT_CIRCUITED | 3 | Group gating, time clamping or an empty BydbQL statement avoided scanning. |



<a name="banyandb-model-v1-StreamResultSemantics"></a>

### StreamResultSemantics
StreamResultSemantics describes how final rows relate to unary Query results.

| Name | Number | Description |
| ---- | ------ | ----------- |
| STREAM_RESULT_SEMANTICS_UNSPECIFIED | 0 |  |
| STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT | 1 | Same query semantics as unary Query, including its unspecified tie order. |
| STREAM_RESULT_SEMANTICS_TRACE_EQUAL_KEY_RUNS | 2 | Trace IDs are merged only within an equal-sort-key run. A trace ID may recur in a later run when lifecycle stages hold different pieces of the trace. |
| STREAM_RESULT_SEMANTICS_STREAM_TIMESTAMP_WINDOW | 3 | Stream IDs are remembered within a timestamp window; an ID may recur later. |


 

 

 



<a name="banyandb_measure_v1_query-proto"></a>
<p align="right"><a href="#top">Top</a></p>

## banyandb/measure/v1/query.proto



<a name="banyandb-measure-v1-DataPoint"></a>

### DataPoint
DataPoint is stored in Measures


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| timestamp | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  | timestamp is in the timeunit of milliseconds. |
| tag_families | [banyandb.model.v1.TagFamily](#banyandb-model-v1-TagFamily) | repeated | tag_families contains tags selected in the projection |
| fields | [DataPoint.Field](#banyandb-measure-v1-DataPoint-Field) | repeated | fields contains fields selected in the projection |
| sid | [uint64](#uint64) |  | sid is the series id of the data point |
| version | [int64](#int64) |  | version is the version of the data point in a series sid, timestamp and version are used to identify a data point |






<a name="banyandb-measure-v1-DataPoint-Field"></a>

### DataPoint.Field



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| name | [string](#string) |  |  |
| value | [banyandb.model.v1.FieldValue](#banyandb-model-v1-FieldValue) |  |  |






<a name="banyandb-measure-v1-DataPointChunk"></a>

### DataPointChunk
DataPointChunk is a part of a streamed measure result. It holds at least one row.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| data_points | [DataPoint](#banyandb-measure-v1-DataPoint) | repeated |  |






<a name="banyandb-measure-v1-InternalDataPoint"></a>

### InternalDataPoint
InternalDataPoint wraps DataPoint with shard information for internal use.
Used in distributed query to distinguish data from different shards.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| data_point | [DataPoint](#banyandb-measure-v1-DataPoint) |  | The actual data point |
| shard_id | [uint32](#uint32) |  | The shard id where this data point comes from |






<a name="banyandb-measure-v1-InternalQueryRequest"></a>

### InternalQueryRequest
InternalQueryRequest is the internal request for distributed query.
Wraps QueryRequest for extensibility.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| request | [QueryRequest](#banyandb-measure-v1-QueryRequest) |  | The actual query request |
| agg_return_partial | [bool](#bool) |  | agg_return_partial when true asks data nodes to return aggregation partials (for reduce at liaison) |






<a name="banyandb-measure-v1-InternalQueryResponse"></a>

### InternalQueryResponse
InternalQueryResponse is the internal response for distributed query.
Contains shard information for proper deduplication.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| data_points | [InternalDataPoint](#banyandb-measure-v1-InternalDataPoint) | repeated | data_points with shard information |
| trace | [banyandb.common.v1.Trace](#banyandb-common-v1-Trace) |  | trace contains the trace information of the query when trace is enabled |
| raw_frame_body | [bytes](#bytes) |  | raw_frame_body contains the vectorized raw frame body |






<a name="banyandb-measure-v1-QueryRequest"></a>

### QueryRequest
QueryRequest is the request contract for query.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| groups | [string](#string) | repeated | groups indicate where the data points are stored. |
| name | [string](#string) |  | name is the identity of a measure. |
| time_range | [banyandb.model.v1.TimeRange](#banyandb-model-v1-TimeRange) |  | time_range is a range query with begin/end time of entities in the timeunit of milliseconds. |
| criteria | [banyandb.model.v1.Criteria](#banyandb-model-v1-Criteria) |  | tag_families are indexed. |
| tag_projection | [banyandb.model.v1.TagProjection](#banyandb-model-v1-TagProjection) |  | tag_projection can be used to select tags of the data points in the response |
| field_projection | [QueryRequest.FieldProjection](#banyandb-measure-v1-QueryRequest-FieldProjection) |  | field_projection can be used to select fields of the data points in the response |
| group_by | [QueryRequest.GroupBy](#banyandb-measure-v1-QueryRequest-GroupBy) |  | group_by groups data points based on their field value for a specific tag and use field_name as the projection name |
| agg | [QueryRequest.Aggregation](#banyandb-measure-v1-QueryRequest-Aggregation) |  | agg aggregates data points based on a field or a tag |
| top | [QueryRequest.Top](#banyandb-measure-v1-QueryRequest-Top) |  | top limits the result based on a particular field. If order_by is specified, top sorts the dataset based on order_by&#39;s output |
| offset | [uint32](#uint32) |  | offset is used to support pagination, together with the following limit. If top is specified, offset processes the dataset based on top&#39;s output |
| limit | [uint32](#uint32) |  | limit is used to impose a boundary on the number of records being returned. If top is specified, limit processes the dataset based on top&#39;s output |
| order_by | [banyandb.model.v1.QueryOrder](#banyandb-model-v1-QueryOrder) |  | order_by is given to specify the sort for a tag. |
| trace | [bool](#bool) |  | trace is used to enable trace for the query |
| stages | [string](#string) | repeated | stages is used to specify the stage of the data points in the lifecycle |
| rewrite_agg_top_n_result | [bool](#bool) |  | rewrite_agg_top_n_result will rewrite agg result to raw data |
| group_mod_revisions | [QueryRequest.GroupModRevisionsEntry](#banyandb-measure-v1-QueryRequest-GroupModRevisionsEntry) | repeated | group_mod_revisions gates the query per group. Keys match entries in `groups`; values are the client&#39;s known mod_revision for that group. Empty map or value 0 means &#34;don&#39;t gate&#34;. A group not listed in the map is not gated. |






<a name="banyandb-measure-v1-QueryRequest-Aggregation"></a>

### QueryRequest.Aggregation



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| function | [banyandb.model.v1.AggregationFunction](#banyandb-model-v1-AggregationFunction) |  |  |
| field_name | [string](#string) |  | field_name must be one of files indicated by the field_projection |
| tag_name | [string](#string) |  | tag_name aggregates over a tag instead of a field. Exactly one of field_name and tag_name must be set. |
| tag_family | [string](#string) |  | tag_family qualifies tag_name; required when tag_name is set. Tag names are only unique within a family, so an unqualified tag_name would be ambiguous on schemas that repeat a name across families. |






<a name="banyandb-measure-v1-QueryRequest-FieldProjection"></a>

### QueryRequest.FieldProjection



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| names | [string](#string) | repeated |  |






<a name="banyandb-measure-v1-QueryRequest-GroupBy"></a>

### QueryRequest.GroupBy



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| tag_projection | [banyandb.model.v1.TagProjection](#banyandb-model-v1-TagProjection) |  | tag_projection must be a subset of the tag_projection of QueryRequest |
| field_name | [string](#string) |  | field_name must be one of fields indicated by field_projection |
| time_bucket | [QueryRequest.GroupBy.TimeBucket](#banyandb-measure-v1-QueryRequest-GroupBy-TimeBucket) |  | time_bucket adds the data point&#39;s timestamp, floored to a bucket boundary, as the leading group key, and re-emits it as the result row&#39;s timestamp. Buckets are anchored at the Unix epoch: bucket_start = ts - ts % width, matching DATE_BIN with a Unix-epoch origin. Unset means no time bucketing — the whole time_range collapses to one row per tag group, as today. |






<a name="banyandb-measure-v1-QueryRequest-GroupBy-TimeBucket"></a>

### QueryRequest.GroupBy.TimeBucket



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| width | [string](#string) |  | width is a duration string using the same units as Measure.interval (&#34;ns&#34;, &#34;us&#34;, &#34;ms&#34;, &#34;s&#34;, &#34;m&#34;, &#34;h&#34;, &#34;d&#34;). Empty means &#34;use the measure&#39;s interval&#34;; if the measure has no interval either, the request is rejected. |






<a name="banyandb-measure-v1-QueryRequest-GroupModRevisionsEntry"></a>

### QueryRequest.GroupModRevisionsEntry



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| key | [string](#string) |  |  |
| value | [int64](#int64) |  |  |






<a name="banyandb-measure-v1-QueryRequest-Top"></a>

### QueryRequest.Top



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| number | [int32](#int32) |  | number set the how many items should be returned |
| field_name | [string](#string) |  | field_name must be one of files indicated by the field_projection |
| field_value_sort | [banyandb.model.v1.Sort](#banyandb-model-v1-Sort) |  | field_value_sort indicates how to sort fields ASC: bottomN DESC: topN UNSPECIFIED: topN |






<a name="banyandb-measure-v1-QueryResponse"></a>

### QueryResponse
QueryResponse is the response for a query to the Query module.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| data_points | [DataPoint](#banyandb-measure-v1-DataPoint) | repeated | data_points are the actual data returned |
| trace | [banyandb.common.v1.Trace](#banyandb-common-v1-Trace) |  | trace contains the trace information of the query when trace is enabled |
| group_statuses | [QueryResponse.GroupStatusesEntry](#banyandb-measure-v1-QueryResponse-GroupStatusesEntry) | repeated | group_statuses reports the per-group gate outcome. Populated even when the query short-circuits because any group failed the gate. |






<a name="banyandb-measure-v1-QueryResponse-GroupStatusesEntry"></a>

### QueryResponse.GroupStatusesEntry



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| key | [string](#string) |  |  |
| value | [banyandb.model.v1.Status](#banyandb-model-v1-Status) |  |  |






<a name="banyandb-measure-v1-StreamQueryRequest"></a>

### StreamQueryRequest
StreamQueryRequest wraps the unary query with the options of its streamed response.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| query | [QueryRequest](#banyandb-measure-v1-QueryRequest) |  | query is the same request Query accepts, with the same defaults. |
| options | [banyandb.model.v1.StreamOptions](#banyandb-model-v1-StreamOptions) |  | options requests chunk sizes and progress events. Absence selects the defaults. |






<a name="banyandb-measure-v1-StreamQueryResponse"></a>

### StreamQueryResponse
StreamQueryResponse is one event of a streamed query. A successful stream is one header,
any number of chunks and progress events, and one trailer. A failed stream ends with a
non-OK status and has no trailer.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| header | [banyandb.model.v1.StreamHeader](#banyandb-model-v1-StreamHeader) |  |  |
| chunk | [DataPointChunk](#banyandb-measure-v1-DataPointChunk) |  |  |
| progress | [banyandb.model.v1.StreamProgress](#banyandb-model-v1-StreamProgress) |  |  |
| trailer | [banyandb.model.v1.StreamTrailer](#banyandb-model-v1-StreamTrailer) |  |  |





 

 

 

 



<a name="banyandb_measure_v1_topn-proto"></a>
<p align="right"><a href="#top">Top</a></p>

## banyandb/measure/v1/topn.proto



<a name="banyandb-measure-v1-InternalTopNPartial"></a>

### InternalTopNPartial
InternalTopNPartial is the partial aggregate of one item over the windows a shard holds in the time range.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| entity | [banyandb.model.v1.Tag](#banyandb-model-v1-Tag) | repeated | entity identifies the item. |
| partial | [banyandb.model.v1.FieldValue](#banyandb-model-v1-FieldValue) | repeated | partial is the partial aggregate: the sum and then the count for MEAN, the sum for SUM, the count for COUNT, the maximum for MAX and the minimum for MIN. |






<a name="banyandb-measure-v1-InternalTopNRequest"></a>

### InternalTopNRequest
InternalTopNRequest is the request a liaison sends to the data nodes for a distributed TopN query
with an aggregation function. It is internal to a cluster.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| request | [TopNRequest](#banyandb-measure-v1-TopNRequest) |  | request is the client&#39;s request. Its agg is the function the partial aggregates are computed for. |
| partial_limit | [int32](#int32) |  | partial_limit is how many items a data node returns for each shard, ranked by the aggregate of the windows that shard holds. |






<a name="banyandb-measure-v1-InternalTopNResponse"></a>

### InternalTopNResponse
InternalTopNResponse is a data node&#39;s answer to an InternalTopNRequest.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| shards | [InternalTopNShard](#banyandb-measure-v1-InternalTopNShard) | repeated | shards contains one answer per shard the data node holds. |
| trace | [banyandb.common.v1.Trace](#banyandb-common-v1-Trace) |  | trace contains the trace information of the query when trace is enabled |






<a name="banyandb-measure-v1-InternalTopNShard"></a>

### InternalTopNShard
InternalTopNShard is the answer of one shard of a data node.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| shard_id | [uint32](#uint32) |  | shard_id is the shard the partial aggregates were computed from. |
| partials | [InternalTopNPartial](#banyandb-measure-v1-InternalTopNPartial) | repeated | partials are the shard&#39;s best items, ranked by their aggregate over the shard&#39;s windows. |






<a name="banyandb-measure-v1-TopNList"></a>

### TopNList
TopNList contains a series of topN items


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| timestamp | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  | timestamp is in the timeunit of milliseconds. |
| items | [TopNList.Item](#banyandb-measure-v1-TopNList-Item) | repeated | items contains top-n items in a list |






<a name="banyandb-measure-v1-TopNList-Item"></a>

### TopNList.Item



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| entity | [banyandb.model.v1.Tag](#banyandb-model-v1-Tag) | repeated |  |
| value | [banyandb.model.v1.FieldValue](#banyandb-model-v1-FieldValue) |  |  |
| version | [int64](#int64) |  |  |
| timestamp | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  |  |






<a name="banyandb-measure-v1-TopNRequest"></a>

### TopNRequest
TopNRequest is the request contract for query.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| groups | [string](#string) | repeated | groups indicate where the data points are stored. |
| name | [string](#string) |  | name is the identity of a measure. |
| time_range | [banyandb.model.v1.TimeRange](#banyandb-model-v1-TimeRange) |  | time_range is a range query with begin/end time of entities in the timeunit of milliseconds. |
| top_n | [int32](#int32) |  | top_n set the how many items should be returned in each list. |
| agg | [banyandb.model.v1.AggregationFunction](#banyandb-model-v1-AggregationFunction) |  | agg aggregates lists grouped by field names in the time_range |
| conditions | [banyandb.model.v1.Condition](#banyandb-model-v1-Condition) | repeated | criteria select counters. Only equals are acceptable. |
| field_value_sort | [banyandb.model.v1.Sort](#banyandb-model-v1-Sort) |  | field_value_sort indicates how to sort fields |
| trace | [bool](#bool) |  | trace is used to enable trace for the query |
| stages | [string](#string) | repeated | stages is used to specify the stage of the data points in the lifecycle |






<a name="banyandb-measure-v1-TopNResponse"></a>

### TopNResponse
TopNResponse is the response for a query to the Query module.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| lists | [TopNList](#banyandb-measure-v1-TopNList) | repeated | lists contain a series topN lists ranked by timestamp if agg_func in query request is specified, lists&#39; size should be one. |
| trace | [banyandb.common.v1.Trace](#banyandb-common-v1-Trace) |  | trace contains the trace information of the query when trace is enabled |





 

 

 

 



<a name="banyandb_common_v1_common-proto"></a>
<p align="right"><a href="#top">Top</a></p>

## banyandb/common/v1/common.proto



<a name="banyandb-common-v1-CloudStorage"></a>

### CloudStorage



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| provider | [string](#string) |  | Cloud provider identifier: &#34;s3&#34;, &#34;gcs&#34;, &#34;azure&#34;. |
| target | [string](#string) |  | Storage bucket or container name (e.g., &#34;banyandb-cold&#34;). |
| identity | [string](#string) |  | Cloud-agnostic IAM identity: - AWS: IAM Role ARN (e.g. &#34;arn:aws:iam::123456789012:role/StorageRole&#34;) - GCP: Service Account email - Azure: Managed Identity Client ID |
| prefix | [string](#string) |  | Optional root prefix within the bucket (e.g., &#34;prod-cluster&#34;). |
| verify_on_save | [bool](#bool) |  | Optional toggle to run a preflight canary probe (Put/Get/Delete) on creation/update before saving. |






<a name="banyandb-common-v1-Group"></a>

### Group
Group is an internal object for Group management


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [Metadata](#banyandb-common-v1-Metadata) |  | metadata define the group&#39;s identity |
| catalog | [Catalog](#banyandb-common-v1-Catalog) |  | catalog denotes which type of data the group contains |
| resource_opts | [ResourceOpts](#banyandb-common-v1-ResourceOpts) |  | resourceOpts indicates the structure of the underlying kv storage |
| updated_at | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  | updated_at indicates when resources of the group are updated |
| created_at | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  | created_at is the first-appearance timestamp; survives updates unchanged. |
| pipeline | [TracePipelineConfig](#banyandb-common-v1-TracePipelineConfig) | optional | pipeline carries the optional group-scoped in-merge retention config. Absent or non-CATALOG_TRACE group means no sampler. |






<a name="banyandb-common-v1-IntervalRule"></a>

### IntervalRule
IntervalRule is a structured duration


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| unit | [IntervalRule.Unit](#banyandb-common-v1-IntervalRule-Unit) |  | unit can only be UNIT_HOUR or UNIT_DAY |
| num | [uint32](#uint32) |  |  |






<a name="banyandb-common-v1-LifecycleStage"></a>

### LifecycleStage



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| name | [string](#string) |  | The stage name (e.g., &#34;warm&#34;, &#34;cold&#34;). This should be a non-empty string. |
| shard_num | [uint32](#uint32) |  | Number of shards allocated for this stage. Must be greater than zero. |
| segment_interval | [IntervalRule](#banyandb-common-v1-IntervalRule) |  | Defines the interval for data segmentation in this stage. This is a required field and uses the IntervalRule structure. |
| ttl | [IntervalRule](#banyandb-common-v1-IntervalRule) |  | Specifies the time-to-live for data in this stage before moving to the next. This is also a required field using the IntervalRule structure. |
| node_selector | [string](#string) |  | Node selector specifying target nodes for this stage. Optional; if provided, it must be a non-empty string. |
| close | [bool](#bool) |  | Indicates whether segments that are no longer live should be closed. |
| replicas | [uint32](#uint32) |  | replicas is the number of replicas for this stage. This is an optional field and defaults to 0. A value of 0 means no replicas, while a value of 1 means one primary shard and one replica. Higher values indicate more replicas. |
| cloud_storage | [CloudStorage](#banyandb-common-v1-CloudStorage) |  | Cloud storage configuration for future offloading of sealed segments to cloud object storage. It is allowed only on closed, non-hot stages of non-property groups. Once configured, the stage cannot be removed or renamed, cloud_storage cannot be cleared, and provider, target, and prefix cannot be changed. Identity and verify_on_save remain mutable. |






<a name="banyandb-common-v1-Metadata"></a>

### Metadata
Metadata is for multi-tenant, multi-model use


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [string](#string) |  | group contains a set of options, like retention policy, max Empty for Group itself; otherwise a path-safe identifier (max 255). |
| name | [string](#string) |  | name of the entity — path-safe identifier used under catalog data roots. |
| id | [uint32](#uint32) |  | id is the unique identifier of the entity if id is not set, the system will generate a unique id |
| create_revision | [int64](#int64) |  | readonly. create_revision is the revision of last creation on this key. |
| mod_revision | [int64](#int64) |  | readonly. mod_revision is the revision of last modification on this key. |






<a name="banyandb-common-v1-Plugin"></a>

### Plugin
Plugin is one link in a pipeline&#39;s processing chain.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| name | [string](#string) |  | name is the operator-facing identity for this link. |
| sampler | [SamplerPlugin](#banyandb-common-v1-SamplerPlugin) |  | sampler owns a keep/drop verdict over a vectorized batch of traces. |






<a name="banyandb-common-v1-ResourceOpts"></a>

### ResourceOpts



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| shard_num | [uint32](#uint32) |  | shard_num is the number of shards |
| segment_interval | [IntervalRule](#banyandb-common-v1-IntervalRule) |  | segment_interval indicates the length of a segment |
| ttl | [IntervalRule](#banyandb-common-v1-IntervalRule) |  | ttl indicates time to live, how long the data will be cached |
| stages | [LifecycleStage](#banyandb-common-v1-LifecycleStage) | repeated | stages defines the ordered lifecycle stages. Data progresses through these stages sequentially. |
| default_stages | [string](#string) | repeated | default_stages is the name of the default stage |
| replicas | [uint32](#uint32) |  | replicas is the number of replicas. This is used to ensure high availability and fault tolerance. This is an optional field and defaults to 0. A value of 0 means no replicas, while a value of 1 means one primary shard and one replica. Higher values indicate more replicas. |






<a name="banyandb-common-v1-SamplerPlugin"></a>

### SamplerPlugin
SamplerPlugin configures a user-supplied native Go plugin (.so) that owns a
keep/drop verdict over a vectorized batch of traces.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| path | [string](#string) |  | path is the plugin .so basename, resolved inside the trusted plugin directory. |
| symbol | [string](#string) |  | symbol is the constructor symbol the engine looks up; defaults to &#34;NewSampler&#34; if empty. |
| abi_version | [uint32](#uint32) |  | abi_version is the ABI version the plugin was built against. |
| config | [google.protobuf.Struct](#google-protobuf-Struct) |  | config is the plugin-defined configuration serialized to canonical JSON for the constructor. |






<a name="banyandb-common-v1-StageRule"></a>

### StageRule
StageRule binds the pipeline to one lifecycle stage and declares that stage&#39;s
retention plugin chain.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| stage | [string](#string) |  | stage is the stage name from the Group&#39;s ResourceOpts.stages. |
| plugins | [Plugin](#banyandb-common-v1-Plugin) | repeated | plugins is the ordered retention chain for this stage. |






<a name="banyandb-common-v1-TracePipelineConfig"></a>

### TracePipelineConfig
TracePipelineConfig is the group-scoped, name-less in-merge retention configuration.
Identity comes from the carrying Group; there is one config per group by construction.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| enabled | [bool](#bool) |  | enabled activates the pipeline. |
| plugins | [Plugin](#banyandb-common-v1-Plugin) | repeated | plugins is the ordered chain of plugins evaluated by enabled events. |
| merge_grace | [google.protobuf.Duration](#google-protobuf-Duration) |  | merge_grace is the per-trace maturity delay for destructive in-merge sampling. The sampler receives only traces whose maximum timestamp is at or before now - merge_grace; newer traces are retained. Strictly positive if set; engine default 2h if unset. |
| finalize_grace | [google.protobuf.Duration](#google-protobuf-Duration) |  | finalize_grace is the per-segment settling window for the scheduled finalization pass. Strictly positive if set; engine default 5m if unset. |
| stages | [StageRule](#banyandb-common-v1-StageRule) | repeated | stages declares per-stage retention rules. |
| schema_names | [string](#string) | repeated | schema_names lists explicit schema names to target within the Group. |
| schema_name_regex | [string](#string) |  | schema_name_regex is an RE2 pattern matched against schema names. |
| enabled_events | [PipelineEvent](#banyandb-common-v1-PipelineEvent) | repeated | enabled_events explicitly selects MERGE and/or FINALIZE for the plugins chain. Empty or omitted means neither event runs. Stage rules are independent. |





 


<a name="banyandb-common-v1-Catalog"></a>

### Catalog


| Name | Number | Description |
| ---- | ------ | ----------- |
| CATALOG_UNSPECIFIED | 0 |  |
| CATALOG_STREAM | 1 |  |
| CATALOG_MEASURE | 2 |  |
| CATALOG_PROPERTY | 3 |  |
| CATALOG_TRACE | 4 |  |



<a name="banyandb-common-v1-IntervalRule-Unit"></a>

### IntervalRule.Unit


| Name | Number | Description |
| ---- | ------ | ----------- |
| UNIT_UNSPECIFIED | 0 |  |
| UNIT_HOUR | 1 |  |
| UNIT_DAY | 2 |  |



<a name="banyandb-common-v1-PipelineEvent"></a>

### PipelineEvent
PipelineEvent identifies a pipeline-wide event that can be independently enabled.

| Name | Number | Description |
| ---- | ------ | ----------- |
| PIPELINE_EVENT_UNSPECIFIED | 0 |  |
| PIPELINE_EVENT_MERGE | 1 | In-merge filter during Hot-phase LSM compaction merges. |
| PIPELINE_EVENT_FINALIZE | 2 | Tail-sampling gate at Hot-phase segment finalization. |


 

 

 



<a name="banyandb_property_v1_property-proto"></a>
<p align="right"><a href="#top">Top</a></p>

## banyandb/property/v1/property.proto



<a name="banyandb-property-v1-Property"></a>

### Property
Property stores the user defined data


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  | metadata is the identity of a property |
| id | [string](#string) |  | id uniquely identifies a property entity within a group/name. May include &#39;/&#39; (schema registry keys); not used as a filesystem path element. 1024 covers BuildPropertyID (kind &#43; &#34;_&#34; &#43; group &#43; &#34;/&#34; &#43; name) at the 255-character name ceiling. |
| tags | [banyandb.model.v1.Tag](#banyandb-model-v1-Tag) | repeated | tag stores the content of a property |
| updated_at | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  | updated_at indicates when the property is updated |





 

 

 

 



<a name="banyandb_property_v1_rpc-proto"></a>
<p align="right"><a href="#top">Top</a></p>

## banyandb/property/v1/rpc.proto



<a name="banyandb-property-v1-ApplyRequest"></a>

### ApplyRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| property | [Property](#banyandb-property-v1-Property) |  |  |
| strategy | [ApplyRequest.Strategy](#banyandb-property-v1-ApplyRequest-Strategy) |  | strategy indicates how to update a property. It defaults to STRATEGY_MERGE |






<a name="banyandb-property-v1-ApplyResponse"></a>

### ApplyResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| created | [bool](#bool) |  | created indicates whether the property existed. True: the property is absent. False: the property existed. |
| tags_num | [uint32](#uint32) |  |  |






<a name="banyandb-property-v1-DeleteRequest"></a>

### DeleteRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [string](#string) |  | groups indicate where the data points are stored. |
| name | [string](#string) |  | name is the identity of a property. |
| id | [string](#string) |  | id is the identity of item in the property. |






<a name="banyandb-property-v1-DeleteResponse"></a>

### DeleteResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| deleted | [bool](#bool) |  |  |






<a name="banyandb-property-v1-InternalDeleteRequest"></a>

### InternalDeleteRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| ids | [bytes](#bytes) | repeated |  |






<a name="banyandb-property-v1-InternalQueryResponse"></a>

### InternalQueryResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| sources | [bytes](#bytes) | repeated |  |
| trace | [banyandb.common.v1.Trace](#banyandb-common-v1-Trace) |  |  |
| deletes | [int64](#int64) | repeated | deletes indicates the property is deleted timestamps, it&#39;s mapping to the sources in the same order if the value is 0, it means the property is not deleted |
| sorted_values | [bytes](#bytes) | repeated | sorted_values contains pre-extracted sort values from shard searches, mapping to sources in the same order for optimized sorting at liaison layer |






<a name="banyandb-property-v1-InternalRepairRequest"></a>

### InternalRepairRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| shard_id | [uint64](#uint64) |  |  |
| id | [bytes](#bytes) |  |  |
| property | [Property](#banyandb-property-v1-Property) |  |  |
| delete_time | [int64](#int64) |  |  |






<a name="banyandb-property-v1-InternalRepairResponse"></a>

### InternalRepairResponse







<a name="banyandb-property-v1-InternalUpdateRequest"></a>

### InternalUpdateRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| id | [bytes](#bytes) |  |  |
| shard_id | [uint64](#uint64) |  |  |
| property | [Property](#banyandb-property-v1-Property) |  |  |






<a name="banyandb-property-v1-QueryOrder"></a>

### QueryOrder



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| tag_name | [string](#string) |  | tag_name is the name of the tag to be ordered. |
| sort | [banyandb.model.v1.Sort](#banyandb-model-v1-Sort) |  | order_by is given to specify the sort for a tag. |






<a name="banyandb-property-v1-QueryRequest"></a>

### QueryRequest
QueryRequest is the request contract for query.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| groups | [string](#string) | repeated | groups indicate where the data points are stored. |
| name | [string](#string) |  | name is created when it receives the first property |
| ids | [string](#string) | repeated | ids is the identities of properties |
| criteria | [banyandb.model.v1.Criteria](#banyandb-model-v1-Criteria) |  | criteria is used to filter properties based on tags |
| tag_projection | [string](#string) | repeated | tag_projection can be used to select tags of the data points in the response |
| limit | [uint32](#uint32) |  |  |
| trace | [bool](#bool) |  | trace is used to enable trace for the query |
| order_by | [QueryOrder](#banyandb-property-v1-QueryOrder) |  | order_by is given to specify the sort for a tag. |






<a name="banyandb-property-v1-QueryResponse"></a>

### QueryResponse
QueryResponse is the response for a query to the Query module.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| properties | [Property](#banyandb-property-v1-Property) | repeated | properties are the actual data returned |
| trace | [banyandb.common.v1.Trace](#banyandb-common-v1-Trace) |  | trace contains the trace information of the query when trace is enabled |





 


<a name="banyandb-property-v1-ApplyRequest-Strategy"></a>

### ApplyRequest.Strategy


| Name | Number | Description |
| ---- | ------ | ----------- |
| STRATEGY_UNSPECIFIED | 0 |  |
| STRATEGY_MERGE | 1 |  |
| STRATEGY_REPLACE | 2 |  |


 

 


<a name="banyandb-property-v1-PropertyService"></a>

### PropertyService


| Method Name | Request Type | Response Type | Description |
| ----------- | ------------ | ------------- | ------------|
| Apply | [ApplyRequest](#banyandb-property-v1-ApplyRequest) | [ApplyResponse](#banyandb-property-v1-ApplyResponse) | Apply creates a property if it&#39;s absent, or update a existed one based on a strategy. |
| Delete | [DeleteRequest](#banyandb-property-v1-DeleteRequest) | [DeleteResponse](#banyandb-property-v1-DeleteResponse) |  |
| Query | [QueryRequest](#banyandb-property-v1-QueryRequest) | [QueryResponse](#banyandb-property-v1-QueryResponse) |  |

 



<a name="banyandb_stream_v1_query-proto"></a>
<p align="right"><a href="#top">Top</a></p>

## banyandb/stream/v1/query.proto



<a name="banyandb-stream-v1-Element"></a>

### Element
Element represents
(stream context) a Span defined in Google Dapper paper or equivalently a Segment in Skywalking.
(Log context) a log


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| element_id | [string](#string) |  | element_id could be span_id of a Span or segment_id of a Segment in the context of stream |
| timestamp | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  | timestamp represents a millisecond 1) either the start time of a Span/Segment, 2) or the timestamp of a log |
| tag_families | [banyandb.model.v1.TagFamily](#banyandb-model-v1-TagFamily) | repeated | fields contains all indexed Field. Some typical names, - stream_id - duration - service_name - service_instance_id - end_time_milliseconds |






<a name="banyandb-stream-v1-ElementChunk"></a>

### ElementChunk
ElementChunk is a part of a streamed stream result. It holds at least one row.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| elements | [Element](#banyandb-stream-v1-Element) | repeated |  |






<a name="banyandb-stream-v1-QueryRequest"></a>

### QueryRequest
QueryRequest is the request contract for query.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| groups | [string](#string) | repeated | groups indicate where the elements are stored. |
| name | [string](#string) |  | name is the identity of a stream. |
| time_range | [banyandb.model.v1.TimeRange](#banyandb-model-v1-TimeRange) |  | time_range is a range query with begin/end time of entities in the timeunit of milliseconds. In the context of stream, it represents the range of the `startTime` for spans/segments, while in the context of Log, it means the range of the timestamp(s) for logs. it is always recommended to specify time range for performance reason |
| offset | [uint32](#uint32) |  | offset is used to support pagination, together with the following limit |
| limit | [uint32](#uint32) |  | limit is used to impose a boundary on the number of records being returned |
| order_by | [banyandb.model.v1.QueryOrder](#banyandb-model-v1-QueryOrder) |  | order_by is given to specify the sort for a field. So far, only fields in the type of Integer are supported |
| criteria | [banyandb.model.v1.Criteria](#banyandb-model-v1-Criteria) |  | tag_families are indexed. |
| projection | [banyandb.model.v1.TagProjection](#banyandb-model-v1-TagProjection) |  | projection can be used to select the key names of the element in the response |
| trace | [bool](#bool) |  | trace is used to enable trace for the query |
| stages | [string](#string) | repeated | stage is used to specify the stage of the query in the lifecycle |
| group_mod_revisions | [QueryRequest.GroupModRevisionsEntry](#banyandb-stream-v1-QueryRequest-GroupModRevisionsEntry) | repeated | group_mod_revisions gates the query per group. Keys match entries in `groups`; values are the client&#39;s known mod_revision for that group. Empty map or value 0 means &#34;don&#39;t gate&#34;. A group not listed in the map is not gated. |






<a name="banyandb-stream-v1-QueryRequest-GroupModRevisionsEntry"></a>

### QueryRequest.GroupModRevisionsEntry



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| key | [string](#string) |  |  |
| value | [int64](#int64) |  |  |






<a name="banyandb-stream-v1-QueryResponse"></a>

### QueryResponse
QueryResponse is the response for a query to the Query module.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| elements | [Element](#banyandb-stream-v1-Element) | repeated | elements are the actual data returned |
| trace | [banyandb.common.v1.Trace](#banyandb-common-v1-Trace) |  | trace contains the trace information of the query when trace is enabled |
| group_statuses | [QueryResponse.GroupStatusesEntry](#banyandb-stream-v1-QueryResponse-GroupStatusesEntry) | repeated | group_statuses reports the per-group gate outcome. Populated even when the query short-circuits because any group failed the gate. |






<a name="banyandb-stream-v1-QueryResponse-GroupStatusesEntry"></a>

### QueryResponse.GroupStatusesEntry



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| key | [string](#string) |  |  |
| value | [banyandb.model.v1.Status](#banyandb-model-v1-Status) |  |  |






<a name="banyandb-stream-v1-StreamQueryRequest"></a>

### StreamQueryRequest
StreamQueryRequest wraps the unary query with the options of its streamed response.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| query | [QueryRequest](#banyandb-stream-v1-QueryRequest) |  | query is the same request Query accepts, with the same defaults. |
| options | [banyandb.model.v1.StreamOptions](#banyandb-model-v1-StreamOptions) |  | options requests chunk sizes and progress events. Absence selects the defaults. |






<a name="banyandb-stream-v1-StreamQueryResponse"></a>

### StreamQueryResponse
StreamQueryResponse is one event of a streamed query. A successful stream is one header,
any number of chunks and progress events, and one trailer. A failed stream ends with a
non-OK status and has no trailer.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| header | [banyandb.model.v1.StreamHeader](#banyandb-model-v1-StreamHeader) |  |  |
| chunk | [ElementChunk](#banyandb-stream-v1-ElementChunk) |  |  |
| progress | [banyandb.model.v1.StreamProgress](#banyandb-model-v1-StreamProgress) |  |  |
| trailer | [banyandb.model.v1.StreamTrailer](#banyandb-model-v1-StreamTrailer) |  |  |





 

 

 

 



<a name="banyandb_trace_v1_query-proto"></a>
<p align="right"><a href="#top">Top</a></p>

## banyandb/trace/v1/query.proto



<a name="banyandb-trace-v1-InternalQueryResponse"></a>

### InternalQueryResponse
InternalQueryResponse is the response of an internal query.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| internal_traces | [InternalTrace](#banyandb-trace-v1-InternalTrace) | repeated | internal_traces is a list of internal traces that match the query. |
| trace_query_result | [banyandb.common.v1.Trace](#banyandb-common-v1-Trace) |  | trace_query_result contains the trace of the query execution if tracing is enabled. |






<a name="banyandb-trace-v1-InternalTrace"></a>

### InternalTrace
InternalTrace is the trace that is used for internal use.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| spans | [Span](#banyandb-trace-v1-Span) | repeated | spans are the spans that belong to this trace. |
| trace_id | [string](#string) |  | trace_id is the unique identifier of the trace. |
| key | [int64](#int64) |  | key is used for sorting. |






<a name="banyandb-trace-v1-QueryRequest"></a>

### QueryRequest
QueryRequest is the request contract for query.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| groups | [string](#string) | repeated | groups indicates the physical data location. |
| name | [string](#string) |  | name is the identity of a trace. |
| time_range | [banyandb.model.v1.TimeRange](#banyandb-model-v1-TimeRange) |  | time_range is a range query with begin/end time of entities in the timeunit of milliseconds. In the context of trace, it represents the range of the `startTime` for spans/segments, it is always recommended to specify time range for performance reason |
| offset | [uint32](#uint32) |  | offset is used to support pagination, together with the following limit |
| limit | [uint32](#uint32) |  | limit is used to impose a boundary on the number of traces being returned, not on the number of their spans. Zero selects the default of 20. |
| order_by | [banyandb.model.v1.QueryOrder](#banyandb-model-v1-QueryOrder) |  | order_by is given to specify the sort for a tag. So far, only tags in the type of Integer are supported |
| criteria | [banyandb.model.v1.Criteria](#banyandb-model-v1-Criteria) |  | criteria is the filter criteria. |
| tag_projection | [string](#string) | repeated | projection can be used to select the names of the tags in the response |
| trace | [bool](#bool) |  | trace is used to enable trace for the query |
| stages | [string](#string) | repeated | stage is used to specify the stage of the query in the lifecycle |
| exclude_span | [bool](#bool) |  | exclude_span omits the raw span bytes from the response; span_id and the projected tags are still returned. Default false keeps the current behavior. |
| group_mod_revisions | [QueryRequest.GroupModRevisionsEntry](#banyandb-trace-v1-QueryRequest-GroupModRevisionsEntry) | repeated | group_mod_revisions gates the query per group. Keys match entries in `groups`; values are the client&#39;s known mod_revision for that group. Empty map or value 0 means &#34;don&#39;t gate&#34;. A group not listed in the map is not gated. |






<a name="banyandb-trace-v1-QueryRequest-GroupModRevisionsEntry"></a>

### QueryRequest.GroupModRevisionsEntry



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| key | [string](#string) |  |  |
| value | [int64](#int64) |  |  |






<a name="banyandb-trace-v1-QueryResponse"></a>

### QueryResponse
QueryResponse is the response of a query.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| traces | [Trace](#banyandb-trace-v1-Trace) | repeated | traces is a list of traces that match the query, with spans grouped by trace ID. |
| trace_query_result | [banyandb.common.v1.Trace](#banyandb-common-v1-Trace) |  | trace_query_result contains the trace of the query execution if tracing is enabled. |
| group_statuses | [QueryResponse.GroupStatusesEntry](#banyandb-trace-v1-QueryResponse-GroupStatusesEntry) | repeated | group_statuses reports the per-group gate outcome. Populated even when the query short-circuits because any group failed the gate. |






<a name="banyandb-trace-v1-QueryResponse-GroupStatusesEntry"></a>

### QueryResponse.GroupStatusesEntry



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| key | [string](#string) |  |  |
| value | [banyandb.model.v1.Status](#banyandb-model-v1-Status) |  |  |






<a name="banyandb-trace-v1-Span"></a>

### Span
Span is a single operation within a trace.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| tags | [banyandb.model.v1.Tag](#banyandb-model-v1-Tag) | repeated | tags are the indexed tags of the span. |
| span | [bytes](#bytes) |  | span is the raw span data. |
| span_id | [string](#string) |  | span_id is the unique identifier of the span. |






<a name="banyandb-trace-v1-StreamQueryRequest"></a>

### StreamQueryRequest
StreamQueryRequest wraps the unary query with the options of its streamed response.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| query | [QueryRequest](#banyandb-trace-v1-QueryRequest) |  | query is the same request Query accepts, with the same defaults. |
| options | [banyandb.model.v1.StreamOptions](#banyandb-model-v1-StreamOptions) |  | options requests chunk sizes and progress events. Absence selects the defaults. |






<a name="banyandb-trace-v1-StreamQueryResponse"></a>

### StreamQueryResponse
StreamQueryResponse is one event of a streamed query. A successful stream is one header,
any number of chunks and progress events, and one trailer. A failed stream ends with a
non-OK status and has no trailer.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| header | [banyandb.model.v1.StreamHeader](#banyandb-model-v1-StreamHeader) |  |  |
| chunk | [TraceChunk](#banyandb-trace-v1-TraceChunk) |  |  |
| progress | [banyandb.model.v1.StreamProgress](#banyandb-model-v1-StreamProgress) |  |  |
| trailer | [banyandb.model.v1.StreamTrailer](#banyandb-model-v1-StreamTrailer) |  |  |






<a name="banyandb-trace-v1-Trace"></a>

### Trace
Trace contains all spans that belong to a single trace ID.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| spans | [Span](#banyandb-trace-v1-Span) | repeated | spans is the list of spans that belong to this trace. |
| trace_id | [string](#string) |  | trace_id is the unique identifier of the trace. |






<a name="banyandb-trace-v1-TraceChunk"></a>

### TraceChunk
TraceChunk is a part of a streamed query result.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| traces | [Trace](#banyandb-trace-v1-Trace) | repeated | traces are complete result entries; a trace is never split over two chunks. |





 

 

 

 



<a name="banyandb_bydbql_v1_query-proto"></a>
<p align="right"><a href="#top">Top</a></p>

## banyandb/bydbql/v1/query.proto



<a name="banyandb-bydbql-v1-QueryRequest"></a>

### QueryRequest
QueryRequest is the main request message for BydbQL queries


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| query | [string](#string) |  | query is the BydbQL query string |
| params | [banyandb.model.v1.TagValue](#banyandb-model-v1-TagValue) | repeated | params are bound to the `?` placeholders in the query string by their order of appearance. The number of params must match the number of placeholders. Accepted variants depend on the placeholder&#39;s position: str/timestamp for TIME values, str/int/null for scalar comparisons, str/int/null/str_array/int_array for IN/MATCH/HAVING value lists (arrays expand in place), and int for LIMIT/OFFSET/TOP N counts. binary_data is rejected everywhere. |






<a name="banyandb-bydbql-v1-QueryResponse"></a>

### QueryResponse
QueryResponse contains the result of a BydbQL query


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| stream_result | [banyandb.stream.v1.QueryResponse](#banyandb-stream-v1-QueryResponse) |  | stream_result is returned for stream queries |
| measure_result | [banyandb.measure.v1.QueryResponse](#banyandb-measure-v1-QueryResponse) |  | measure_result is returned for measure queries |
| property_result | [banyandb.property.v1.QueryResponse](#banyandb-property-v1-QueryResponse) |  | property_result is returned for property queries |
| trace_result | [banyandb.trace.v1.QueryResponse](#banyandb-trace-v1-QueryResponse) |  | trace_result is returned for trace queries |
| topn_result | [banyandb.measure.v1.TopNResponse](#banyandb-measure-v1-TopNResponse) |  | topn_result is returned for TopN queries |






<a name="banyandb-bydbql-v1-StreamQueryHeader"></a>

### StreamQueryHeader
StreamQueryHeader is the first event of a successful stream.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| header | [banyandb.model.v1.StreamHeader](#banyandb-model-v1-StreamHeader) |  |  |
| result_type | [StreamQueryResultType](#banyandb-bydbql-v1-StreamQueryResultType) |  | result_type is never unspecified. Every chunk of the stream has this type. |






<a name="banyandb-bydbql-v1-StreamQueryRequest"></a>

### StreamQueryRequest
StreamQueryRequest runs a BydbQL statement and streams its result.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| query | [QueryRequest](#banyandb-bydbql-v1-QueryRequest) |  | query is the statement and its parameters, as in Query. |
| options | [banyandb.model.v1.StreamOptions](#banyandb-model-v1-StreamOptions) |  | options control the delivery of the result. They do not change the result. |






<a name="banyandb-bydbql-v1-StreamQueryResponse"></a>

### StreamQueryResponse
StreamQueryResponse is one event: a header, then chunks and progress in any order, then a trailer.
A stream that ends without a trailer has failed, and its chunks are only a part of the result.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| header | [StreamQueryHeader](#banyandb-bydbql-v1-StreamQueryHeader) |  |  |
| measure_chunk | [banyandb.measure.v1.DataPointChunk](#banyandb-measure-v1-DataPointChunk) |  |  |
| stream_chunk | [banyandb.stream.v1.ElementChunk](#banyandb-stream-v1-ElementChunk) |  |  |
| trace_chunk | [banyandb.trace.v1.TraceChunk](#banyandb-trace-v1-TraceChunk) |  |  |
| progress | [banyandb.model.v1.StreamProgress](#banyandb-model-v1-StreamProgress) |  |  |
| trailer | [banyandb.model.v1.StreamTrailer](#banyandb-model-v1-StreamTrailer) |  |  |





 


<a name="banyandb-bydbql-v1-StreamQueryResultType"></a>

### StreamQueryResultType
StreamQueryResultType identifies the row type even for an empty result.

| Name | Number | Description |
| ---- | ------ | ----------- |
| STREAM_QUERY_RESULT_TYPE_UNSPECIFIED | 0 |  |
| STREAM_QUERY_RESULT_TYPE_MEASURE | 1 |  |
| STREAM_QUERY_RESULT_TYPE_STREAM | 2 |  |
| STREAM_QUERY_RESULT_TYPE_TRACE | 3 |  |


 

 

 



<a name="banyandb_bydbql_v1_rpc-proto"></a>
<p align="right"><a href="#top">Top</a></p>

## banyandb/bydbql/v1/rpc.proto


 

 

 


<a name="banyandb-bydbql-v1-BydbQLService"></a>

### BydbQLService
BydbQLService provides query interface for BanyanDB Query Language (BydbQL)

| Method Name | Request Type | Response Type | Description |
| ----------- | ------------ | ------------- | ------------|
| Query | [QueryRequest](#banyandb-bydbql-v1-QueryRequest) | [QueryResponse](#banyandb-bydbql-v1-QueryResponse) | Query executes a generic BydbQL query with explicit FROM clause This endpoint requires the query to specify the resource type and name in the FROM clause (e.g., &#34;FROM STREAM sw&#34;, &#34;FROM MEASURE metrics&#34;) |
| StreamQuery | [StreamQueryRequest](#banyandb-bydbql-v1-StreamQueryRequest) | [StreamQueryResponse](#banyandb-bydbql-v1-StreamQueryResponse) stream | StreamQuery executes a BydbQL query and returns its result as a stream of events. Trace, measure and stream queries are supported. TopN and property queries return UNIMPLEMENTED; use Query for them. |

 



<a name="banyandb_schema_v1_barrier-proto"></a>
<p align="right"><a href="#top">Top</a></p>

## banyandb/schema/v1/barrier.proto



<a name="banyandb-schema-v1-AwaitRevisionAppliedRequest"></a>

### AwaitRevisionAppliedRequest
AwaitRevisionAppliedRequest carries the minimum mod_revision the caller is
waiting for and a wall-clock budget for the wait.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| min_revision | [int64](#int64) |  |  |
| timeout | [google.protobuf.Duration](#google-protobuf-Duration) |  |  |






<a name="banyandb-schema-v1-AwaitRevisionAppliedResponse"></a>

### AwaitRevisionAppliedResponse
AwaitRevisionAppliedResponse reports whether every node reached the target
revision before the timeout, and lists laggards otherwise.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| applied | [bool](#bool) |  |  |
| laggards | [NodeLaggard](#banyandb-schema-v1-NodeLaggard) | repeated |  |






<a name="banyandb-schema-v1-AwaitSchemaAppliedRequest"></a>

### AwaitSchemaAppliedRequest
AwaitSchemaAppliedRequest pairs each key with a per-key minimum revision.
keys is capped at 10000 server-side; exceeding the cap returns
InvalidArgument. A min_revisions entry of 0 means &#34;just present, any
revision&#34;.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| keys | [SchemaKey](#banyandb-schema-v1-SchemaKey) | repeated |  |
| min_revisions | [int64](#int64) | repeated |  |
| timeout | [google.protobuf.Duration](#google-protobuf-Duration) |  |  |






<a name="banyandb-schema-v1-AwaitSchemaAppliedResponse"></a>

### AwaitSchemaAppliedResponse
AwaitSchemaAppliedResponse reports whether every requested key is present at
or above its target revision on every node.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| applied | [bool](#bool) |  |  |
| laggards | [NodeLaggard](#banyandb-schema-v1-NodeLaggard) | repeated |  |






<a name="banyandb-schema-v1-AwaitSchemaDeletedRequest"></a>

### AwaitSchemaDeletedRequest
AwaitSchemaDeletedRequest names the keys that must disappear from every
node&#39;s cache before the call returns.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| keys | [SchemaKey](#banyandb-schema-v1-SchemaKey) | repeated |  |
| timeout | [google.protobuf.Duration](#google-protobuf-Duration) |  |  |






<a name="banyandb-schema-v1-AwaitSchemaDeletedResponse"></a>

### AwaitSchemaDeletedResponse
AwaitSchemaDeletedResponse reports whether every node has removed the
requested keys.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| applied | [bool](#bool) |  |  |
| laggards | [NodeLaggard](#banyandb-schema-v1-NodeLaggard) | repeated |  |






<a name="banyandb-schema-v1-NodeLaggard"></a>

### NodeLaggard
NodeLaggard reports a single cluster member (peer liaison or data node)
that has not caught up to the requested schema state. missing_keys is
populated by AwaitSchemaApplied responses; still_present_keys by
AwaitSchemaDeleted responses. reason is set when the laggard exists for a
non-default cause (e.g. &#34;evicted_during_poll&#34; when the cluster transitioned
the member from Active to Evictable mid-call); empty otherwise.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| node | [string](#string) |  |  |
| current_mod_revision | [int64](#int64) |  |  |
| missing_keys | [SchemaKey](#banyandb-schema-v1-SchemaKey) | repeated |  |
| still_present_keys | [SchemaKey](#banyandb-schema-v1-SchemaKey) | repeated |  |
| reason | [string](#string) |  |  |






<a name="banyandb-schema-v1-SchemaKey"></a>

### SchemaKey
SchemaKey identifies a schema resource by kind and name. Valid kind values:
&#34;measure&#34;, &#34;stream&#34;, &#34;trace&#34;, &#34;property&#34;, &#34;index_rule&#34;,
&#34;index_rule_binding&#34;, &#34;group&#34;, &#34;top_n_aggregation&#34;.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| kind | [string](#string) |  |  |
| group | [string](#string) |  |  |
| name | [string](#string) |  |  |





 

 

 


<a name="banyandb-schema-v1-SchemaBarrierService"></a>

### SchemaBarrierService
SchemaBarrierService lets clients block until every data node in the cluster
has caught up to a target schema state. The standalone implementation lands
in Step 1.8; the distributed liaison fan-out lands in Steps 1.15-1.17.

| Method Name | Request Type | Response Type | Description |
| ----------- | ------------ | ------------- | ------------|
| AwaitRevisionApplied | [AwaitRevisionAppliedRequest](#banyandb-schema-v1-AwaitRevisionAppliedRequest) | [AwaitRevisionAppliedResponse](#banyandb-schema-v1-AwaitRevisionAppliedResponse) | AwaitRevisionApplied blocks until every data node&#39;s local schema cache has observed mod_revision &gt;= min_revision, or the timeout elapses. |
| AwaitSchemaApplied | [AwaitSchemaAppliedRequest](#banyandb-schema-v1-AwaitSchemaAppliedRequest) | [AwaitSchemaAppliedResponse](#banyandb-schema-v1-AwaitSchemaAppliedResponse) | AwaitSchemaApplied blocks until every data node reports all requested keys present at or above the per-key mod_revision. |
| AwaitSchemaDeleted | [AwaitSchemaDeletedRequest](#banyandb-schema-v1-AwaitSchemaDeletedRequest) | [AwaitSchemaDeletedResponse](#banyandb-schema-v1-AwaitSchemaDeletedResponse) | AwaitSchemaDeleted blocks until every data node has removed all requested keys from its cache. |

 



<a name="banyandb_cluster_v1_node_schema_status-proto"></a>
<p align="right"><a href="#top">Top</a></p>

## banyandb/cluster/v1/node_schema_status.proto



<a name="banyandb-cluster-v1-GetAbsentKeysRequest"></a>

### GetAbsentKeysRequest
GetAbsentKeysRequest names the keys whose absence the caller wants to
confirm.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| keys | [banyandb.schema.v1.SchemaKey](#banyandb-schema-v1-SchemaKey) | repeated |  |






<a name="banyandb-cluster-v1-GetAbsentKeysResponse"></a>

### GetAbsentKeysResponse
GetAbsentKeysResponse partitions the requested keys into absent and
still-present subsets.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| absent_keys | [banyandb.schema.v1.SchemaKey](#banyandb-schema-v1-SchemaKey) | repeated |  |
| still_present_keys | [banyandb.schema.v1.SchemaKey](#banyandb-schema-v1-SchemaKey) | repeated |  |






<a name="banyandb-cluster-v1-GetKeyRevisionsRequest"></a>

### GetKeyRevisionsRequest
GetKeyRevisionsRequest names the keys whose per-key revisions the caller
wants to inspect.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| keys | [banyandb.schema.v1.SchemaKey](#banyandb-schema-v1-SchemaKey) | repeated |  |






<a name="banyandb-cluster-v1-GetKeyRevisionsResponse"></a>

### GetKeyRevisionsResponse
GetKeyRevisionsResponse lists per-key revisions in the same order the
caller supplied keys.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| revisions | [KeyRevision](#banyandb-cluster-v1-KeyRevision) | repeated |  |






<a name="banyandb-cluster-v1-GetMaxRevisionRequest"></a>

### GetMaxRevisionRequest
GetMaxRevisionRequest carries no parameters; the node returns its current
max mod_revision.






<a name="banyandb-cluster-v1-GetMaxRevisionResponse"></a>

### GetMaxRevisionResponse
GetMaxRevisionResponse holds the node&#39;s current max mod_revision.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| max_mod_revision | [int64](#int64) |  |  |






<a name="banyandb-cluster-v1-KeyRevision"></a>

### KeyRevision
KeyRevision pairs a SchemaKey with the node&#39;s local mod_revision and
presence flag.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| key | [banyandb.schema.v1.SchemaKey](#banyandb-schema-v1-SchemaKey) |  |  |
| mod_revision | [int64](#int64) |  |  |
| present | [bool](#bool) |  |  |





 

 

 


<a name="banyandb-cluster-v1-NodeSchemaStatusService"></a>

### NodeSchemaStatusService
NodeSchemaStatusService is exposed by every data node so the liaison can
inspect each node&#39;s local schema cache when satisfying a SchemaBarrierService
request. The implementation lands in Step 2.1.

| Method Name | Request Type | Response Type | Description |
| ----------- | ------------ | ------------- | ------------|
| GetMaxRevision | [GetMaxRevisionRequest](#banyandb-cluster-v1-GetMaxRevisionRequest) | [GetMaxRevisionResponse](#banyandb-cluster-v1-GetMaxRevisionResponse) | GetMaxRevision returns the highest mod_revision currently observed by the node&#39;s schema cache. |
| GetKeyRevisions | [GetKeyRevisionsRequest](#banyandb-cluster-v1-GetKeyRevisionsRequest) | [GetKeyRevisionsResponse](#banyandb-cluster-v1-GetKeyRevisionsResponse) | GetKeyRevisions returns the per-key mod_revision observed by the node, and a presence flag for each key. |
| GetAbsentKeys | [GetAbsentKeysRequest](#banyandb-cluster-v1-GetAbsentKeysRequest) | [GetAbsentKeysResponse](#banyandb-cluster-v1-GetAbsentKeysResponse) | GetAbsentKeys partitions the requested keys into those the node has already removed and those that are still present. |

 



<a name="banyandb_cluster_v1_rpc-proto"></a>
<p align="right"><a href="#top">Top</a></p>

## banyandb/cluster/v1/rpc.proto



<a name="banyandb-cluster-v1-FileInfo"></a>

### FileInfo
Information about an individual file within a part.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| name | [string](#string) |  | File identifier (e.g., &#34;primary&#34;, &#34;timestamps&#34;, &#34;tagFamilies:seriesId&#34;). |
| offset | [uint32](#uint32) |  | Byte offset of this file&#39;s slice within this request&#39;s chunk_data. |
| size | [uint32](#uint32) |  | Length in bytes of this file&#39;s slice in this chunk; a file may span several chunks, and a zero-length file is a size-0 slice, which may sit at offset == len(chunk_data). |






<a name="banyandb-cluster-v1-HealthCheckRequest"></a>

### HealthCheckRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| service_name | [string](#string) |  |  |






<a name="banyandb-cluster-v1-HealthCheckResponse"></a>

### HealthCheckResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| service_name | [string](#string) |  |  |
| status | [banyandb.model.v1.Status](#banyandb-model-v1-Status) |  |  |
| error | [string](#string) |  |  |






<a name="banyandb-cluster-v1-PartInfo"></a>

### PartInfo
Information about a part contained within a chunk.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| id | [uint64](#uint64) |  | Unique identifier for this part. |
| files | [FileInfo](#banyandb-cluster-v1-FileInfo) | repeated | Information about individual files within this part. |
| compressed_size_bytes | [uint64](#uint64) |  | Compressed size in bytes from partMetadata. |
| uncompressed_size_bytes | [uint64](#uint64) |  | Uncompressed size in bytes from partMetadata. |
| total_count | [uint64](#uint64) |  | Total count from partMetadata. |
| blocks_count | [uint64](#uint64) |  | Blocks count from partMetadata. |
| min_timestamp | [int64](#int64) |  | Minimum timestamp from partMetadata. |
| max_timestamp | [int64](#int64) |  | Maximum timestamp from partMetadata. |
| min_key | [int64](#int64) |  | Minimum user-provided key for sidx. |
| max_key | [int64](#int64) |  | Maximum user-provided key for sidx. |
| part_type | [string](#string) |  | Part type. |






<a name="banyandb-cluster-v1-PartResult"></a>

### PartResult
PartResult contains the result for individual parts.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| success | [bool](#bool) |  | Whether this part was processed successfully. |
| error | [string](#string) |  | Error message if processing failed. |
| bytes_processed | [uint32](#uint32) |  | Number of bytes processed for this part. |






<a name="banyandb-cluster-v1-ScanRequest"></a>

### ScanRequest
ScanRequest opens a server-streaming scan on a data node.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| topic | [string](#string) |  |  |
| message_id | [uint64](#uint64) |  |  |
| body | [bytes](#bytes) |  |  |
| version_info | [VersionInfo](#banyandb-cluster-v1-VersionInfo) |  |  |
| group | [string](#string) |  |  |
| sender_node | [string](#string) |  |  |
| sender_role | [string](#string) |  |  |
| sender_tier | [string](#string) |  |  |
| max_chunk_bytes | [uint64](#uint64) |  | max_chunk_bytes is the liaison&#39;s cap for one chunk body. |
| max_chunk_rows | [uint32](#uint32) |  | max_chunk_rows is the liaison&#39;s cap for one chunk&#39;s rows. |
| idle_timeout_ms | [uint32](#uint32) |  | idle_timeout_ms is how long the liaison lets the scan stay silent, neither a chunk nor a heartbeat, before it fails the stream. The data node heartbeats well within it. Zero selects the data node&#39;s default. |






<a name="banyandb-cluster-v1-ScanResponse"></a>

### ScanResponse
ScanResponse is one chunk. The last chunk has last = true and may carry an
empty body; an error chunk ends the stream. A response with an empty body and
last = false is a heartbeat: the node is still scanning and has nothing to send.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| message_id | [uint64](#uint64) |  |  |
| seq | [uint32](#uint32) |  |  |
| body | [bytes](#bytes) |  |  |
| last | [bool](#bool) |  |  |
| error | [string](#string) |  |  |
| status | [banyandb.model.v1.Status](#banyandb-model-v1-Status) |  |  |
| trace | [banyandb.common.v1.Trace](#banyandb-common-v1-Trace) |  | trace carries the data node&#39;s query trace on the last chunk when tracing is on. |
| version_compatibility | [VersionCompatibility](#banyandb-cluster-v1-VersionCompatibility) |  |  |






<a name="banyandb-cluster-v1-SendRequest"></a>

### SendRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| topic | [string](#string) |  |  |
| message_id | [uint64](#uint64) |  |  |
| body | [bytes](#bytes) |  |  |
| batch_mod | [bool](#bool) |  |  |
| version_info | [VersionInfo](#banyandb-cluster-v1-VersionInfo) |  | version_info contains version information |
| group | [string](#string) |  | group is the business group associated with this message. |
| sender_node | [string](#string) |  | sender_node is the BanyanDB node name of the sender; set only on the first message of a stream. |
| sender_role | [string](#string) |  | sender_role is the role of the sender node; set only on the first message of a stream. |
| sender_tier | [string](#string) |  | sender_tier is the storage tier label of the sender node; set only on the first message of a stream. |






<a name="banyandb-cluster-v1-SendResponse"></a>

### SendResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| message_id | [uint64](#uint64) |  |  |
| error | [string](#string) |  |  |
| body | [bytes](#bytes) |  |  |
| status | [banyandb.model.v1.Status](#banyandb-model-v1-Status) |  |  |
| version_compatibility | [VersionCompatibility](#banyandb-cluster-v1-VersionCompatibility) |  | version_compatibility contains version compatibility information when status indicates version issues |






<a name="banyandb-cluster-v1-SyncCompletion"></a>

### SyncCompletion
SyncCompletion contains completion information for the sync operation.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| total_bytes_sent | [uint64](#uint64) |  | Total bytes sent for validation. |
| total_parts_sent | [uint32](#uint32) |  | Total number of parts sent. |
| total_chunks | [uint32](#uint32) |  | Total number of chunks in this sync. |






<a name="banyandb-cluster-v1-SyncMetadata"></a>

### SyncMetadata
SyncMetadata contains metadata for the sync operation.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [string](#string) |  | Group name (stream/measure). |
| shard_id | [uint32](#uint32) |  | Shard identifier. |
| topic | [string](#string) |  | Sync topic (stream-part-sync or measure-part-sync). |
| timestamp | [int64](#int64) |  | Timestamp when sync started. |
| total_parts | [uint32](#uint32) |  | Total number of parts being synced. |
| sender_node | [string](#string) |  | sender_node is the BanyanDB node name of the sender. |
| sender_role | [string](#string) |  | sender_role is the role of the sender node. |
| sender_tier | [string](#string) |  | sender_tier is the storage tier label of the sender node. |






<a name="banyandb-cluster-v1-SyncPartRequest"></a>

### SyncPartRequest
Chunked Sync Service Messages.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| session_id | [string](#string) |  | Unique session identifier for this sync operation. |
| chunk_index | [uint32](#uint32) |  | Current chunk index (0-based). |
| chunk_data | [bytes](#bytes) |  | Actual chunk data. |
| chunk_checksum | [string](#string) |  | Lowercase hexadecimal CRC-32 (IEEE) of chunk_data, without zero padding (queue.ChunkChecksum). |
| parts_info | [PartInfo](#banyandb-cluster-v1-PartInfo) | repeated | Information about parts contained in this chunk. |
| metadata | [SyncMetadata](#banyandb-cluster-v1-SyncMetadata) |  | Sent with first chunk (chunk_index = 0). |
| completion | [SyncCompletion](#banyandb-cluster-v1-SyncCompletion) |  | Sent with last chunk to finalize. |
| version_info | [VersionInfo](#banyandb-cluster-v1-VersionInfo) |  | version_info contains version information |






<a name="banyandb-cluster-v1-SyncPartResponse"></a>

### SyncPartResponse
SyncPartResponse contains the response for a sync part request.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| session_id | [string](#string) |  |  |
| chunk_index | [uint32](#uint32) |  |  |
| status | [SyncStatus](#banyandb-cluster-v1-SyncStatus) |  |  |
| error | [string](#string) |  |  |
| sync_result | [SyncResult](#banyandb-cluster-v1-SyncResult) |  | Final result when sync completes. |
| version_compatibility | [VersionCompatibility](#banyandb-cluster-v1-VersionCompatibility) |  | version_compatibility contains version compatibility information when status indicates version issues |






<a name="banyandb-cluster-v1-SyncResult"></a>

### SyncResult
SyncResult contains the result of a sync operation.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| success | [bool](#bool) |  | Whether entire sync was successful. |
| total_bytes_received | [uint64](#uint64) |  | Total bytes received. |
| duration_ms | [int64](#int64) |  | Time taken for sync in milliseconds. |
| chunks_received | [uint32](#uint32) |  | Number of chunks successfully received. |
| parts_received | [uint32](#uint32) |  | Number of parts successfully received. |
| parts_results | [PartResult](#banyandb-cluster-v1-PartResult) | repeated | Results for each part. |






<a name="banyandb-cluster-v1-VersionCompatibility"></a>

### VersionCompatibility



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| supported | [bool](#bool) |  | supported indicates whether the client version is supported |
| server_api_version | [string](#string) |  | server_api_version is the API version of the server |
| supported_api_versions | [string](#string) | repeated | supported_api_versions lists API versions supported by the server |
| server_file_format_version | [string](#string) |  | server_file_format_version is the file format version of the server |
| supported_file_format_versions | [string](#string) | repeated | supported_file_format_versions lists file format versions supported by the server |
| reason | [string](#string) |  | reason provides human-readable explanation of version incompatibility |






<a name="banyandb-cluster-v1-VersionInfo"></a>

### VersionInfo



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| file_format_version | [string](#string) |  | file_format_version indicates the file format version used |
| compatible_file_format_version | [string](#string) | repeated | compatible_file_format_version lists backward compatible versions |
| api_version | [string](#string) |  | api_version indicates the API semantic version |





 


<a name="banyandb-cluster-v1-SyncStatus"></a>

### SyncStatus
SyncStatus represents the status of a sync operation.

| Name | Number | Description |
| ---- | ------ | ----------- |
| SYNC_STATUS_UNSPECIFIED | 0 | Unspecified status. |
| SYNC_STATUS_CHUNK_RECEIVED | 1 | Chunk received and validated successfully. |
| SYNC_STATUS_CHUNK_CHECKSUM_MISMATCH | 2 | Chunk checksum validation failed. |
| SYNC_STATUS_CHUNK_OUT_OF_ORDER | 3 | Chunk received out of expected order. |
| SYNC_STATUS_SESSION_NOT_FOUND | 4 | Session ID not recognized. |
| SYNC_STATUS_SYNC_COMPLETE | 5 | Entire sync operation completed successfully. |
| SYNC_STATUS_VERSION_UNSUPPORTED | 6 | Version not supported for sync operations. |
| SYNC_STATUS_FORMAT_VERSION_MISMATCH | 7 | File format version incompatible. |
| SYNC_STATUS_SERVER_BUSY | 8 | Receiver under memory pressure; sender should back off and retry the whole part. |


 

 


<a name="banyandb-cluster-v1-ChunkedSyncService"></a>

### ChunkedSyncService
ChunkedSyncService provides streaming sync capabilities for chunked data transfer.

| Method Name | Request Type | Response Type | Description |
| ----------- | ------------ | ------------- | ------------|
| SyncPart | [SyncPartRequest](#banyandb-cluster-v1-SyncPartRequest) stream | [SyncPartResponse](#banyandb-cluster-v1-SyncPartResponse) stream | SyncPart synchronizes part data using chunked transfer. |


<a name="banyandb-cluster-v1-Service"></a>

### Service


| Method Name | Request Type | Response Type | Description |
| ----------- | ------------ | ------------- | ------------|
| Send | [SendRequest](#banyandb-cluster-v1-SendRequest) stream | [SendResponse](#banyandb-cluster-v1-SendResponse) stream |  |
| HealthCheck | [HealthCheckRequest](#banyandb-cluster-v1-HealthCheckRequest) | [HealthCheckResponse](#banyandb-cluster-v1-HealthCheckResponse) |  |
| Scan | [ScanRequest](#banyandb-cluster-v1-ScanRequest) | [ScanResponse](#banyandb-cluster-v1-ScanResponse) stream | Scan streams the chunks of one query result from a data node. |

 



<a name="banyandb_common_v1_rpc-proto"></a>
<p align="right"><a href="#top">Top</a></p>

## banyandb/common/v1/rpc.proto



<a name="banyandb-common-v1-APIVersion"></a>

### APIVersion
APIVersion is the version of the API


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| version | [string](#string) |  | version is the version of the API |
| revision | [string](#string) |  | revision is the commit hash of the API |






<a name="banyandb-common-v1-GetAPIVersionRequest"></a>

### GetAPIVersionRequest
GetAPIVersionRequest is the request for GetAPIVersion

empty






<a name="banyandb-common-v1-GetAPIVersionResponse"></a>

### GetAPIVersionResponse
GetAPIVersionResponse is the response for GetAPIVersion


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| version | [APIVersion](#banyandb-common-v1-APIVersion) |  | version is the version of the API |





 

 

 


<a name="banyandb-common-v1-Service"></a>

### Service
Service is the service for the API

| Method Name | Request Type | Response Type | Description |
| ----------- | ------------ | ------------- | ------------|
| GetAPIVersion | [GetAPIVersionRequest](#banyandb-common-v1-GetAPIVersionRequest) | [GetAPIVersionResponse](#banyandb-common-v1-GetAPIVersionResponse) | GetAPIVersion returns the version of the API |

 



<a name="banyandb_database_v1_database-proto"></a>
<p align="right"><a href="#top">Top</a></p>

## banyandb/database/v1/database.proto



<a name="banyandb-database-v1-Node"></a>

### Node



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  |  |
| roles | [Role](#banyandb-database-v1-Role) | repeated |  |
| grpc_address | [string](#string) |  |  |
| http_address | [string](#string) |  |  |
| created_at | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  |  |
| labels | [Node.LabelsEntry](#banyandb-database-v1-Node-LabelsEntry) | repeated | labels is a set of key-value pairs to describe the node. |
| property_repair_gossip_grpc_address | [string](#string) |  |  |
| property_schema_grpc_address | [string](#string) |  |  |
| property_schema_gossip_grpc_address | [string](#string) |  |  |
| version | [banyandb.cluster.v1.VersionInfo](#banyandb-cluster-v1-VersionInfo) |  | version reports the file format versions the node accepts and its API version. |
| tz_name | [string](#string) |  | tz_name is the IANA name of the node&#39;s local time zone, for example &#34;Asia/Shanghai&#34;. It is empty when the node cannot determine the name, which means &#34;unknown&#34; rather than &#34;matches whatever the other side reports&#34;. |






<a name="banyandb-database-v1-Node-LabelsEntry"></a>

### Node.LabelsEntry



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| key | [string](#string) |  |  |
| value | [string](#string) |  |  |






<a name="banyandb-database-v1-Shard"></a>

### Shard



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| id | [uint64](#uint64) |  |  |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  |  |
| catalog | [banyandb.common.v1.Catalog](#banyandb-common-v1-Catalog) |  |  |
| node | [string](#string) |  |  |
| total | [uint32](#uint32) |  |  |
| updated_at | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  |  |
| created_at | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  |  |





 


<a name="banyandb-database-v1-Role"></a>

### Role


| Name | Number | Description |
| ---- | ------ | ----------- |
| ROLE_UNSPECIFIED | 0 |  |
| ROLE_META | 1 |  |
| ROLE_DATA | 2 |  |
| ROLE_LIAISON | 3 |  |


 

 

 



<a name="banyandb_database_v1_schema-proto"></a>
<p align="right"><a href="#top">Top</a></p>

## banyandb/database/v1/schema.proto



<a name="banyandb-database-v1-Entity"></a>

### Entity



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| tag_names | [string](#string) | repeated |  |






<a name="banyandb-database-v1-FieldSpec"></a>

### FieldSpec
FieldSpec is the specification of field


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| name | [string](#string) |  | name is the identity of a field |
| field_type | [FieldType](#banyandb-database-v1-FieldType) |  | field_type denotes the type of field value |
| encoding_method | [EncodingMethod](#banyandb-database-v1-EncodingMethod) |  | **Deprecated.** Deprecated: ignored by the storage engine, which selects encoding automatically. Retained for compatibility with existing schemas; new schemas should omit this field. |
| compression_method | [CompressionMethod](#banyandb-database-v1-CompressionMethod) |  | compression_method indicates how to compress data during writing |






<a name="banyandb-database-v1-IndexRule"></a>

### IndexRule
IndexRule defines how to generate indices based on tags and the index type
IndexRule should bind to a subject through an IndexRuleBinding to generate proper indices.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  | metadata define the rule&#39;s identity |
| tags | [string](#string) | repeated | tags are the combination that refers to an indexed object If the elements in tags are more than 1, the object will generate a multi-tag index Caveat: All tags in a multi-tag MUST have an identical IndexType |
| type | [IndexRule.Type](#banyandb-database-v1-IndexRule-Type) |  | type is the IndexType of this IndexObject. |
| updated_at | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  | updated_at indicates when the IndexRule is updated |
| analyzer | [string](#string) |  | analyzer analyzes tag value to support the full-text searching for TYPE_INVERTED indices. available analyzers are: - &#34;standard&#34; provides grammar based tokenization - &#34;simple&#34; breaks text into tokens at any non-letter character, such as numbers, spaces, hyphens and apostrophes, discards non-letter characters, and changes uppercase to lowercase. - &#34;keyword&#34; is a “noop” analyzer which returns the entire input string as a single token. - &#34;url&#34; breaks test into tokens at any non-letter and non-digit character. |
| no_sort | [bool](#bool) |  | no_sort indicates whether the index is not for sorting. |
| created_at | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  | created_at is the first-appearance timestamp; survives updates unchanged. |






<a name="banyandb-database-v1-IndexRuleBinding"></a>

### IndexRuleBinding
IndexRuleBinding is a bridge to connect severalIndexRules to a subject
This binding is valid between begin_at_nanoseconds and expire_at_nanoseconds, that provides flexible strategies
to control how to generate time series indices.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  | metadata is the identity of this binding |
| rules | [string](#string) | repeated | rules refers to the IndexRule |
| subject | [Subject](#banyandb-database-v1-Subject) |  | subject indicates the subject of binding action |
| begin_at | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  | begin_at_nanoseconds is the timestamp, after which the binding will be active |
| expire_at | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  | expire_at_nanoseconds it the timestamp, after which the binding will be inactive expire_at_nanoseconds must be larger than begin_at_nanoseconds |
| updated_at | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  | updated_at indicates when the IndexRuleBinding is updated |
| created_at | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  | created_at is the first-appearance timestamp; survives updates unchanged. |






<a name="banyandb-database-v1-Measure"></a>

### Measure
Measure intends to store data point


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  | metadata is the identity of a measure |
| tag_families | [TagFamilySpec](#banyandb-database-v1-TagFamilySpec) | repeated | tag_families are for filter measures |
| fields | [FieldSpec](#banyandb-database-v1-FieldSpec) | repeated | fields denote measure values |
| entity | [Entity](#banyandb-database-v1-Entity) |  | entity indicates which tags will be to generate a series and shard a measure |
| interval | [string](#string) |  | interval indicates how frequently to send a data point valid time units are &#34;ns&#34;, &#34;us&#34; (or &#34;µs&#34;), &#34;ms&#34;, &#34;s&#34;, &#34;m&#34;, &#34;h&#34;, &#34;d&#34;. |
| updated_at | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  | updated_at indicates when the measure is updated |
| index_mode | [bool](#bool) |  | index_mode specifies whether the data should be stored exclusively in the index, meaning it will not be stored in the data storage system. |
| sharding_key | [ShardingKey](#banyandb-database-v1-ShardingKey) |  | sharding_key lists the tags which decide the shard of a data point. The entity decides it if sharding_key is not set. The shard also decides which liaison ranks the data point for a TopNAggregation, so every one of these tags should be in group_by_tag_names of each TopNAggregation of this measure. |
| created_at | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  | created_at is the first-appearance timestamp; survives updates unchanged. |






<a name="banyandb-database-v1-Property"></a>

### Property
Property stores the user defined data


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  | metadata is the identity of a property |
| tags | [TagSpec](#banyandb-database-v1-TagSpec) | repeated | tag stores the content of a property |
| updated_at | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  | updated_at indicates when the property is updated |
| created_at | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  | created_at is the first-appearance timestamp; survives updates unchanged. |






<a name="banyandb-database-v1-ShardingKey"></a>

### ShardingKey



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| tag_names | [string](#string) | repeated |  |






<a name="banyandb-database-v1-Stream"></a>

### Stream
Stream intends to store streaming data, for example, traces or logs


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  | metadata is the identity of a trace series |
| tag_families | [TagFamilySpec](#banyandb-database-v1-TagFamilySpec) | repeated | tag_families |
| entity | [Entity](#banyandb-database-v1-Entity) |  | entity indicates how to generate a series and shard a stream |
| updated_at | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  | updated_at indicates when the stream is updated |
| created_at | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  | created_at is the first-appearance timestamp; survives updates unchanged. |






<a name="banyandb-database-v1-Subject"></a>

### Subject
Subject defines which stream or measure would generate indices


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| catalog | [banyandb.common.v1.Catalog](#banyandb-common-v1-Catalog) |  | catalog is where the subject belongs to todo validate plugin exist bug https://github.com/bufbuild/protoc-gen-validate/issues/672 |
| name | [string](#string) |  | name refers to a stream or measure in a particular catalog |






<a name="banyandb-database-v1-TagFamilySpec"></a>

### TagFamilySpec



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| name | [string](#string) |  |  |
| tags | [TagSpec](#banyandb-database-v1-TagSpec) | repeated | tags defines accepted tags |






<a name="banyandb-database-v1-TagSpec"></a>

### TagSpec



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| name | [string](#string) |  |  |
| type | [TagType](#banyandb-database-v1-TagType) |  |  |






<a name="banyandb-database-v1-TopNAggregation"></a>

### TopNAggregation
TopNAggregation generates offline TopN statistics for a measure&#39;s TopN approximation


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  | metadata is the identity of an aggregation |
| source_measure | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  | source_measure denotes the data source of this aggregation |
| field_name | [string](#string) |  | field_name is the name of field used for ranking |
| field_value_sort | [banyandb.model.v1.Sort](#banyandb-model-v1-Sort) |  | field_value_sort indicates how to sort fields ASC: bottomN DESC: topN UNSPECIFIED: topN &#43; bottomN todo validate plugin exist bug https://github.com/bufbuild/protoc-gen-validate/issues/672 |
| group_by_tag_names | [string](#string) | repeated | group_by_tag_names groups data points into statistical counters. It should contain all the tags of the source measure&#39;s sharding_key, or of its entity if sharding_key is not set. Otherwise, a group spans several shards, and with several liaisons its TopN entries can be lost silently. The server accepts such an aggregation and logs a warning. |
| criteria | [banyandb.model.v1.Criteria](#banyandb-model-v1-Criteria) |  | criteria select partial data points from measure |
| counters_number | [int32](#int32) |  | counters_number sets the number of counters to be tracked. The default value is 1000 |
| lru_size | [int32](#int32) |  | lru_size defines how much entry is allowed to be maintained in the memory |
| updated_at | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  | updated_at indicates when the measure is updated |
| created_at | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  | created_at is the first-appearance timestamp; survives updates unchanged. |






<a name="banyandb-database-v1-Trace"></a>

### Trace
Trace defines a tracing-specific storage resource.
It is suitable for storing traces and spans.
The name of a Trace is a logical namespace within a group,
while the group of a Trace corresponds to a physical directory.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  | metadata is the identity of the trace resource. |
| tags | [TraceTagSpec](#banyandb-database-v1-TraceTagSpec) | repeated | tags are the specification of tags. |
| trace_id_tag_name | [string](#string) |  | trace_id_tag_name is the name of the tag that stores the trace ID. |
| timestamp_tag_name | [string](#string) |  | timestamp_tag_name is the name of the tag that stores the timestamp. |
| updated_at | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  | updated_at indicates when the trace resource is updated. |
| span_id_tag_name | [string](#string) |  | span_id_tag_name is the name of the tag that stores the span ID. |
| created_at | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  | created_at is the first-appearance timestamp; survives updates unchanged. |






<a name="banyandb-database-v1-TraceTagSpec"></a>

### TraceTagSpec
TraceTagSpec defines the specification of a tag in a trace.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| name | [string](#string) |  | name is the name of the tag. |
| type | [TagType](#banyandb-database-v1-TagType) |  | type is the type of the tag. |





 


<a name="banyandb-database-v1-CompressionMethod"></a>

### CompressionMethod


| Name | Number | Description |
| ---- | ------ | ----------- |
| COMPRESSION_METHOD_UNSPECIFIED | 0 |  |
| COMPRESSION_METHOD_ZSTD | 1 |  |



<a name="banyandb-database-v1-EncodingMethod"></a>

### EncodingMethod
Deprecated: encoding is selected automatically by the storage engine.
Retained to read existing schemas; callers should omit FieldSpec.encoding_method.

| Name | Number | Description |
| ---- | ------ | ----------- |
| ENCODING_METHOD_UNSPECIFIED | 0 |  |
| ENCODING_METHOD_GORILLA | 1 |  |



<a name="banyandb-database-v1-FieldType"></a>

### FieldType


| Name | Number | Description |
| ---- | ------ | ----------- |
| FIELD_TYPE_UNSPECIFIED | 0 |  |
| FIELD_TYPE_STRING | 1 |  |
| FIELD_TYPE_INT | 2 |  |
| FIELD_TYPE_DATA_BINARY | 3 |  |
| FIELD_TYPE_FLOAT | 4 |  |



<a name="banyandb-database-v1-IndexRule-Type"></a>

### IndexRule.Type
Type determine the index structure under the hood

| Name | Number | Description |
| ---- | ------ | ----------- |
| TYPE_UNSPECIFIED | 0 |  |
| TYPE_INVERTED | 1 |  |
| TYPE_SKIPPING | 2 |  |
| TYPE_TREE | 3 | TYPE_TREE is a tree index, which is used for storing hierarchical data. |



<a name="banyandb-database-v1-TagType"></a>

### TagType


| Name | Number | Description |
| ---- | ------ | ----------- |
| TAG_TYPE_UNSPECIFIED | 0 |  |
| TAG_TYPE_STRING | 1 |  |
| TAG_TYPE_INT | 2 |  |
| TAG_TYPE_STRING_ARRAY | 3 |  |
| TAG_TYPE_INT_ARRAY | 4 |  |
| TAG_TYPE_DATA_BINARY | 5 |  |
| TAG_TYPE_TIMESTAMP | 6 |  |


 

 

 



<a name="banyandb_database_v1_rpc-proto"></a>
<p align="right"><a href="#top">Top</a></p>

## banyandb/database/v1/rpc.proto



<a name="banyandb-database-v1-DataInfo"></a>

### DataInfo
DataInfo contains data storage information for a specific node.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| node | [Node](#banyandb-database-v1-Node) |  | node is the node that stores this data. |
| segment_info | [SegmentInfo](#banyandb-database-v1-SegmentInfo) | repeated | segment_info contains information about each segment on this node. |
| data_size_bytes | [int64](#int64) |  | data_size_bytes is the total size of data on this node in bytes. |






<a name="banyandb-database-v1-GetClusterStateRequest"></a>

### GetClusterStateRequest







<a name="banyandb-database-v1-GetClusterStateResponse"></a>

### GetClusterStateResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| route_tables | [GetClusterStateResponse.RouteTablesEntry](#banyandb-database-v1-GetClusterStateResponse-RouteTablesEntry) | repeated | Liaison node: map&#39;s key could be &#34;tire1&#34; and &#34;tire2&#34;. tire1 route traffic between liaison nodes, tire2 spread data among data nodes Data node: map&#39;s key could be &#34;property&#34; for gossip. Lifecycle agent: map&#39;s key could be the next stage&#39;s name. |






<a name="banyandb-database-v1-GetClusterStateResponse-RouteTablesEntry"></a>

### GetClusterStateResponse.RouteTablesEntry



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| key | [string](#string) |  |  |
| value | [RouteTable](#banyandb-database-v1-RouteTable) |  |  |






<a name="banyandb-database-v1-GetCurrentNodeRequest"></a>

### GetCurrentNodeRequest







<a name="banyandb-database-v1-GetCurrentNodeResponse"></a>

### GetCurrentNodeResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| node | [Node](#banyandb-database-v1-Node) |  |  |






<a name="banyandb-database-v1-GroupDeletionTask"></a>

### GroupDeletionTask
GroupDeletionTask represents the status of a group deletion operation.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| current_phase | [GroupDeletionTask.Phase](#banyandb-database-v1-GroupDeletionTask-Phase) |  | current_phase is the current phase of the deletion task. |
| total_counts | [GroupDeletionTask.TotalCountsEntry](#banyandb-database-v1-GroupDeletionTask-TotalCountsEntry) | repeated | total_counts maps resource types to their total count. |
| deleted_counts | [GroupDeletionTask.DeletedCountsEntry](#banyandb-database-v1-GroupDeletionTask-DeletedCountsEntry) | repeated | deleted_counts maps resource types to the count of deleted resources. |
| total_data_size_bytes | [int64](#int64) |  | total_data_size_bytes is the total size of data to be deleted in bytes. |
| deleted_data_size_bytes | [int64](#int64) |  | deleted_data_size_bytes is the size of data that has been deleted in bytes. |
| message | [string](#string) |  | message provides additional information about the task status. |
| created_at | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  | created_at is the timestamp when the task was created. |
| updated_at | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  | updated_at is the timestamp when the task was last updated. |






<a name="banyandb-database-v1-GroupDeletionTask-DeletedCountsEntry"></a>

### GroupDeletionTask.DeletedCountsEntry



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| key | [string](#string) |  |  |
| value | [int32](#int32) |  |  |






<a name="banyandb-database-v1-GroupDeletionTask-TotalCountsEntry"></a>

### GroupDeletionTask.TotalCountsEntry



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| key | [string](#string) |  |  |
| value | [int32](#int32) |  |  |






<a name="banyandb-database-v1-GroupRegistryServiceCreateRequest"></a>

### GroupRegistryServiceCreateRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [banyandb.common.v1.Group](#banyandb-common-v1-Group) |  |  |






<a name="banyandb-database-v1-GroupRegistryServiceCreateResponse"></a>

### GroupRegistryServiceCreateResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| mod_revision | [int64](#int64) |  | mod_revision is the schema revision assigned by the server on successful create/update. |






<a name="banyandb-database-v1-GroupRegistryServiceDeleteRequest"></a>

### GroupRegistryServiceDeleteRequest
GroupRegistryServiceDeleteRequest is the request for deleting a group.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [string](#string) |  | group is the name of the group to delete. |
| dry_run | [bool](#bool) |  | dry_run indicates whether to perform a dry run without actually deleting data. When true, returns what would be deleted without making changes. |
| force | [bool](#bool) |  | force indicates whether to force delete the group even if it contains data. When false, deletion will fail if the group is not empty. |
| data_only | [bool](#bool) |  | data_only indicates whether to delete only data files without removing metadata. When true, metadata are preserved. |






<a name="banyandb-database-v1-GroupRegistryServiceDeleteResponse"></a>

### GroupRegistryServiceDeleteResponse
GroupRegistryServiceDeleteResponse is the response for deleting a group.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| schema_info | [SchemaInfo](#banyandb-database-v1-SchemaInfo) |  | schema_info contains the schema resources that would be deleted (populated in dry-run mode). |
| delete_time | [int64](#int64) |  | delete_time is the server-assigned tombstone timestamp in unix nanos. |
| mod_revision | [int64](#int64) |  | mod_revision is the schema revision of the tombstone; zero if the server did not record one. |






<a name="banyandb-database-v1-GroupRegistryServiceExistRequest"></a>

### GroupRegistryServiceExistRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [string](#string) |  |  |






<a name="banyandb-database-v1-GroupRegistryServiceExistResponse"></a>

### GroupRegistryServiceExistResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| has_group | [bool](#bool) |  |  |






<a name="banyandb-database-v1-GroupRegistryServiceGetRequest"></a>

### GroupRegistryServiceGetRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [string](#string) |  |  |






<a name="banyandb-database-v1-GroupRegistryServiceGetResponse"></a>

### GroupRegistryServiceGetResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [banyandb.common.v1.Group](#banyandb-common-v1-Group) |  |  |






<a name="banyandb-database-v1-GroupRegistryServiceInspectRequest"></a>

### GroupRegistryServiceInspectRequest
GroupRegistryServiceInspectRequest is the request for inspecting a group&#39;s detailed information.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [string](#string) |  | group is the name of the group to inspect. |






<a name="banyandb-database-v1-GroupRegistryServiceInspectResponse"></a>

### GroupRegistryServiceInspectResponse
GroupRegistryServiceInspectResponse is the response for inspecting a group.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [banyandb.common.v1.Group](#banyandb-common-v1-Group) |  | group contains the group metadata. |
| schema_info | [SchemaInfo](#banyandb-database-v1-SchemaInfo) |  | schema_info contains information about all schemas in the group. |
| data_info | [DataInfo](#banyandb-database-v1-DataInfo) | repeated | data_info contains data storage information for each node. |
| liaison_info | [LiaisonInfo](#banyandb-database-v1-LiaisonInfo) | repeated | liaison_info contains information about pending operations in liaison. |






<a name="banyandb-database-v1-GroupRegistryServiceListRequest"></a>

### GroupRegistryServiceListRequest







<a name="banyandb-database-v1-GroupRegistryServiceListResponse"></a>

### GroupRegistryServiceListResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [banyandb.common.v1.Group](#banyandb-common-v1-Group) | repeated |  |






<a name="banyandb-database-v1-GroupRegistryServiceQueryRequest"></a>

### GroupRegistryServiceQueryRequest
GroupRegistryServiceQueryRequest is the request for querying a group deletion task.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [string](#string) |  | group is the name of the group whose deletion task to query. |






<a name="banyandb-database-v1-GroupRegistryServiceQueryResponse"></a>

### GroupRegistryServiceQueryResponse
GroupRegistryServiceQueryResponse is the response for querying a group deletion task.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| task | [GroupDeletionTask](#banyandb-database-v1-GroupDeletionTask) |  | task contains the status of the deletion task. |






<a name="banyandb-database-v1-GroupRegistryServiceUpdateRequest"></a>

### GroupRegistryServiceUpdateRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [banyandb.common.v1.Group](#banyandb-common-v1-Group) |  |  |






<a name="banyandb-database-v1-GroupRegistryServiceUpdateResponse"></a>

### GroupRegistryServiceUpdateResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| mod_revision | [int64](#int64) |  | mod_revision is the schema revision assigned by the server on successful create/update. |






<a name="banyandb-database-v1-IndexRuleBindingRegistryServiceCreateRequest"></a>

### IndexRuleBindingRegistryServiceCreateRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| index_rule_binding | [IndexRuleBinding](#banyandb-database-v1-IndexRuleBinding) |  |  |






<a name="banyandb-database-v1-IndexRuleBindingRegistryServiceCreateResponse"></a>

### IndexRuleBindingRegistryServiceCreateResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| mod_revision | [int64](#int64) |  | mod_revision is the schema revision assigned by the server on successful create/update. |






<a name="banyandb-database-v1-IndexRuleBindingRegistryServiceDeleteRequest"></a>

### IndexRuleBindingRegistryServiceDeleteRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  |  |






<a name="banyandb-database-v1-IndexRuleBindingRegistryServiceDeleteResponse"></a>

### IndexRuleBindingRegistryServiceDeleteResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| deleted | [bool](#bool) |  |  |
| delete_time | [int64](#int64) |  | delete_time is the server-assigned tombstone timestamp in unix nanos. |
| mod_revision | [int64](#int64) |  | mod_revision is the schema revision of the tombstone; zero if the server did not record one. |






<a name="banyandb-database-v1-IndexRuleBindingRegistryServiceExistRequest"></a>

### IndexRuleBindingRegistryServiceExistRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  |  |






<a name="banyandb-database-v1-IndexRuleBindingRegistryServiceExistResponse"></a>

### IndexRuleBindingRegistryServiceExistResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| has_group | [bool](#bool) |  |  |
| has_index_rule_binding | [bool](#bool) |  |  |






<a name="banyandb-database-v1-IndexRuleBindingRegistryServiceGetRequest"></a>

### IndexRuleBindingRegistryServiceGetRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  |  |






<a name="banyandb-database-v1-IndexRuleBindingRegistryServiceGetResponse"></a>

### IndexRuleBindingRegistryServiceGetResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| index_rule_binding | [IndexRuleBinding](#banyandb-database-v1-IndexRuleBinding) |  |  |






<a name="banyandb-database-v1-IndexRuleBindingRegistryServiceListRequest"></a>

### IndexRuleBindingRegistryServiceListRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [string](#string) |  |  |






<a name="banyandb-database-v1-IndexRuleBindingRegistryServiceListResponse"></a>

### IndexRuleBindingRegistryServiceListResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| index_rule_binding | [IndexRuleBinding](#banyandb-database-v1-IndexRuleBinding) | repeated |  |






<a name="banyandb-database-v1-IndexRuleBindingRegistryServiceUpdateRequest"></a>

### IndexRuleBindingRegistryServiceUpdateRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| index_rule_binding | [IndexRuleBinding](#banyandb-database-v1-IndexRuleBinding) |  |  |






<a name="banyandb-database-v1-IndexRuleBindingRegistryServiceUpdateResponse"></a>

### IndexRuleBindingRegistryServiceUpdateResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| mod_revision | [int64](#int64) |  | mod_revision is the schema revision assigned by the server on successful create/update. |






<a name="banyandb-database-v1-IndexRuleRegistryServiceCreateRequest"></a>

### IndexRuleRegistryServiceCreateRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| index_rule | [IndexRule](#banyandb-database-v1-IndexRule) |  |  |






<a name="banyandb-database-v1-IndexRuleRegistryServiceCreateResponse"></a>

### IndexRuleRegistryServiceCreateResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| mod_revision | [int64](#int64) |  | mod_revision is the schema revision assigned by the server on successful create/update. |






<a name="banyandb-database-v1-IndexRuleRegistryServiceDeleteRequest"></a>

### IndexRuleRegistryServiceDeleteRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  |  |






<a name="banyandb-database-v1-IndexRuleRegistryServiceDeleteResponse"></a>

### IndexRuleRegistryServiceDeleteResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| deleted | [bool](#bool) |  |  |
| delete_time | [int64](#int64) |  | delete_time is the server-assigned tombstone timestamp in unix nanos. |
| mod_revision | [int64](#int64) |  | mod_revision is the schema revision of the tombstone; zero if the server did not record one. |






<a name="banyandb-database-v1-IndexRuleRegistryServiceExistRequest"></a>

### IndexRuleRegistryServiceExistRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  |  |






<a name="banyandb-database-v1-IndexRuleRegistryServiceExistResponse"></a>

### IndexRuleRegistryServiceExistResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| has_group | [bool](#bool) |  |  |
| has_index_rule | [bool](#bool) |  |  |






<a name="banyandb-database-v1-IndexRuleRegistryServiceGetRequest"></a>

### IndexRuleRegistryServiceGetRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  |  |






<a name="banyandb-database-v1-IndexRuleRegistryServiceGetResponse"></a>

### IndexRuleRegistryServiceGetResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| index_rule | [IndexRule](#banyandb-database-v1-IndexRule) |  |  |






<a name="banyandb-database-v1-IndexRuleRegistryServiceListRequest"></a>

### IndexRuleRegistryServiceListRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [string](#string) |  |  |






<a name="banyandb-database-v1-IndexRuleRegistryServiceListResponse"></a>

### IndexRuleRegistryServiceListResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| index_rule | [IndexRule](#banyandb-database-v1-IndexRule) | repeated |  |






<a name="banyandb-database-v1-IndexRuleRegistryServiceUpdateRequest"></a>

### IndexRuleRegistryServiceUpdateRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| index_rule | [IndexRule](#banyandb-database-v1-IndexRule) |  |  |






<a name="banyandb-database-v1-IndexRuleRegistryServiceUpdateResponse"></a>

### IndexRuleRegistryServiceUpdateResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| mod_revision | [int64](#int64) |  | mod_revision is the schema revision assigned by the server on successful create/update. |






<a name="banyandb-database-v1-InvertedIndexInfo"></a>

### InvertedIndexInfo
InvertedIndexInfo contains information about the inverted index.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| data_count | [int64](#int64) |  | data_count is the number of entries in the inverted index. |
| data_size_bytes | [int64](#int64) |  | data_size_bytes is the size of the inverted index in bytes. |






<a name="banyandb-database-v1-LiaisonInfo"></a>

### LiaisonInfo
LiaisonInfo contains information about pending operations in liaison.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| pending_write_data_count | [int64](#int64) |  | pending_write_data_count is the number of data entries waiting to be written. |
| pending_sync_part_count | [int64](#int64) |  | pending_sync_part_count is the number of parts waiting to be synchronized. |
| pending_sync_data_size_bytes | [int64](#int64) |  | pending_sync_data_size_bytes is the size of data waiting to be synchronized in bytes. |
| pending_handoff_part_count | [int64](#int64) |  | pending_handoff_part_count is the number of parts waiting for handoff. |
| pending_handoff_data_size_bytes | [int64](#int64) |  | pending_handoff_data_size_bytes is the size of data waiting for handoff in bytes. |






<a name="banyandb-database-v1-MeasureRegistryServiceCreateRequest"></a>

### MeasureRegistryServiceCreateRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| measure | [Measure](#banyandb-database-v1-Measure) |  |  |






<a name="banyandb-database-v1-MeasureRegistryServiceCreateResponse"></a>

### MeasureRegistryServiceCreateResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| mod_revision | [int64](#int64) |  |  |






<a name="banyandb-database-v1-MeasureRegistryServiceDeleteRequest"></a>

### MeasureRegistryServiceDeleteRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  |  |






<a name="banyandb-database-v1-MeasureRegistryServiceDeleteResponse"></a>

### MeasureRegistryServiceDeleteResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| deleted | [bool](#bool) |  |  |
| delete_time | [int64](#int64) |  | delete_time is the server-assigned tombstone timestamp in unix nanos. |
| mod_revision | [int64](#int64) |  | mod_revision is the schema revision of the tombstone; zero if the server did not record one. |






<a name="banyandb-database-v1-MeasureRegistryServiceExistRequest"></a>

### MeasureRegistryServiceExistRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  |  |






<a name="banyandb-database-v1-MeasureRegistryServiceExistResponse"></a>

### MeasureRegistryServiceExistResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| has_group | [bool](#bool) |  |  |
| has_measure | [bool](#bool) |  |  |






<a name="banyandb-database-v1-MeasureRegistryServiceGetRequest"></a>

### MeasureRegistryServiceGetRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  |  |






<a name="banyandb-database-v1-MeasureRegistryServiceGetResponse"></a>

### MeasureRegistryServiceGetResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| measure | [Measure](#banyandb-database-v1-Measure) |  |  |






<a name="banyandb-database-v1-MeasureRegistryServiceListRequest"></a>

### MeasureRegistryServiceListRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [string](#string) |  |  |






<a name="banyandb-database-v1-MeasureRegistryServiceListResponse"></a>

### MeasureRegistryServiceListResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| measure | [Measure](#banyandb-database-v1-Measure) | repeated |  |






<a name="banyandb-database-v1-MeasureRegistryServiceUpdateRequest"></a>

### MeasureRegistryServiceUpdateRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| measure | [Measure](#banyandb-database-v1-Measure) |  |  |






<a name="banyandb-database-v1-MeasureRegistryServiceUpdateResponse"></a>

### MeasureRegistryServiceUpdateResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| mod_revision | [int64](#int64) |  |  |






<a name="banyandb-database-v1-ObjectSnapshot"></a>

### ObjectSnapshot
ObjectSnapshot carries a schema object as two layers so the agent can compute
both fingerprints: cache is what the node stored, runtime is what it has
materialized and is actually serving. runtime is omitted when it equals cache
(group and indexRule have no derived structure) or when nothing is
materialized yet -- the agent then takes the runtime fingerprint from cache.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [string](#string) |  | group the object belongs to. Always set, so an all-groups stream (empty request group) is self-describing. |
| kind | [string](#string) |  |  |
| name | [string](#string) |  |  |
| cache | [SchemaBody](#banyandb-database-v1-SchemaBody) |  |  |
| runtime | [SchemaBody](#banyandb-database-v1-SchemaBody) |  |  |






<a name="banyandb-database-v1-PropertyRegistryServiceCreateRequest"></a>

### PropertyRegistryServiceCreateRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| property | [Property](#banyandb-database-v1-Property) |  |  |






<a name="banyandb-database-v1-PropertyRegistryServiceCreateResponse"></a>

### PropertyRegistryServiceCreateResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| mod_revision | [int64](#int64) |  |  |






<a name="banyandb-database-v1-PropertyRegistryServiceDeleteRequest"></a>

### PropertyRegistryServiceDeleteRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  |  |






<a name="banyandb-database-v1-PropertyRegistryServiceDeleteResponse"></a>

### PropertyRegistryServiceDeleteResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| deleted | [bool](#bool) |  |  |
| delete_time | [int64](#int64) |  | delete_time is the server-assigned tombstone timestamp in unix nanos. |
| mod_revision | [int64](#int64) |  | mod_revision is the schema revision of the tombstone; zero if the server did not record one. |






<a name="banyandb-database-v1-PropertyRegistryServiceExistRequest"></a>

### PropertyRegistryServiceExistRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  |  |






<a name="banyandb-database-v1-PropertyRegistryServiceExistResponse"></a>

### PropertyRegistryServiceExistResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| has_group | [bool](#bool) |  |  |
| has_property | [bool](#bool) |  |  |






<a name="banyandb-database-v1-PropertyRegistryServiceGetRequest"></a>

### PropertyRegistryServiceGetRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  |  |






<a name="banyandb-database-v1-PropertyRegistryServiceGetResponse"></a>

### PropertyRegistryServiceGetResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| property | [Property](#banyandb-database-v1-Property) |  |  |






<a name="banyandb-database-v1-PropertyRegistryServiceListRequest"></a>

### PropertyRegistryServiceListRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [string](#string) |  |  |






<a name="banyandb-database-v1-PropertyRegistryServiceListResponse"></a>

### PropertyRegistryServiceListResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| properties | [Property](#banyandb-database-v1-Property) | repeated |  |






<a name="banyandb-database-v1-PropertyRegistryServiceUpdateRequest"></a>

### PropertyRegistryServiceUpdateRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| property | [Property](#banyandb-database-v1-Property) |  |  |






<a name="banyandb-database-v1-PropertyRegistryServiceUpdateResponse"></a>

### PropertyRegistryServiceUpdateResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| mod_revision | [int64](#int64) |  |  |






<a name="banyandb-database-v1-RouteTable"></a>

### RouteTable
RouteTable represents a collection of nodes grouped by their health state.
It provides a view of nodes that are registered, actively healthy, and those being evicted.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| registered | [Node](#banyandb-database-v1-Node) | repeated | registered contains all nodes that have been discovered and registered in this route. |
| active | [string](#string) | repeated | active contains node names (Node.Metadata.Name) that are currently healthy and can handle requests. |
| evictable | [string](#string) | repeated | evictable contains node names (Node.Metadata.Name) that are unhealthy and being retried before eviction. |






<a name="banyandb-database-v1-SIDXInfo"></a>

### SIDXInfo
SIDXInfo contains information about sidx.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| data_count | [int64](#int64) |  | data_count is the number of entries in sidx. |
| data_size_bytes | [int64](#int64) |  | data_size_bytes is the size of sidx in bytes. |
| part_count | [int64](#int64) |  | part_count is the number of parts in sidx. |






<a name="banyandb-database-v1-SchemaBody"></a>

### SchemaBody
SchemaBody is a schema object&#39;s proto body plus the index rules it is hashed
against. payload holds the object itself as an Any: FODC never discriminates
the catalog type -- it only needs GetMetadata() (via interface, to clear the
volatile identity fields) and a deterministic marshal -- so a single Any
replaces a per-type oneof and keeps the hash algorithm out of the data path.
bound_index_rule_refs indexes into the group&#39;s SchemaRuleTable, naming the
derived rule set the agent hashes with the body without shipping each rule
body per resource.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| payload | [google.protobuf.Any](#google-protobuf-Any) |  |  |
| bound_index_rule_refs | [uint32](#uint32) | repeated |  |






<a name="banyandb-database-v1-SchemaInfo"></a>

### SchemaInfo
SchemaInfo contains information about all schema objects in a group.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| streams | [string](#string) | repeated | streams is the list of stream names in the group. |
| measures | [string](#string) | repeated | measures is the list of measure names in the group. |
| traces | [string](#string) | repeated | traces is the list of trace names in the group. |
| properties | [string](#string) | repeated | properties is the list of property names in the group. |
| index_rules | [string](#string) | repeated | index_rules is the list of index rule names in the group. |
| index_rule_bindings | [string](#string) | repeated | index_rule_bindings is the list of index rule binding names in the group. |
| topn_aggregations | [string](#string) | repeated | topn_aggregations is the list of TopN aggregation names in the group. |






<a name="banyandb-database-v1-SchemaRuleTable"></a>

### SchemaRuleTable
SchemaRuleTable carries a slice of a group&#39;s content-deduplicated index-rule
bodies. Every SchemaBody.bound_index_rule_refs in the group indexes into the
full table, so a rule bound to many resources -- and folded into both the
cache and runtime layers -- travels the wire once instead of once per
(resource, layer). A runtime-stale rule body differs in content from its cache
counterpart, so the two occupy distinct entries and the cache-vs-runtime
fingerprint divergence stays observable.

A group with hundreds of rules would overflow a single gRPC message, so the
table is split across multiple SchemaRuleTable events (all preceding the
group&#39;s object events); the agent concatenates them in arrival order, which
preserves every ref&#39;s index.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [string](#string) |  |  |
| rules | [IndexRule](#banyandb-database-v1-IndexRule) | repeated |  |






<a name="banyandb-database-v1-SchemaSnapshotTrailer"></a>

### SchemaSnapshotTrailer
SchemaSnapshotTrailer terminates one group&#39;s objects. A single-group stream
sends one trailer before EOF; an all-groups stream sends one trailer per group
(each following that group&#39;s object events), then EOF.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [string](#string) |  | group these objects belong to. |
| node | [string](#string) |  | node echoes the responding node id so the agent can detect a misrouted response in a mixed-version cluster. |
| object_count | [uint32](#uint32) |  | object_count is the number of object events sent for this group; the agent verifies it against what it received and retries once on a mismatch. |
| errors | [string](#string) | repeated | errors are failures observed collecting this group. They surface on GroupLifecycleInfo.errors but do not fail the stream. |






<a name="banyandb-database-v1-SegmentInfo"></a>

### SegmentInfo
SegmentInfo contains information about a specific time segment.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| segment_id | [string](#string) |  | segment_id is the unique identifier of the segment. |
| time_range_start | [string](#string) |  | time_range_start is the start time of the segment. |
| time_range_end | [string](#string) |  | time_range_end is the end time of the segment. |
| shard_info | [ShardInfo](#banyandb-database-v1-ShardInfo) | repeated | shard_info contains information about each shard in this segment. |
| series_index_info | [SeriesIndexInfo](#banyandb-database-v1-SeriesIndexInfo) |  | series_index_info contains information about the series index. |






<a name="banyandb-database-v1-SeriesIndexInfo"></a>

### SeriesIndexInfo
SeriesIndexInfo contains information about the series index.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| data_count | [int64](#int64) |  | data_count is the number of entries in the series index. |
| data_size_bytes | [int64](#int64) |  | data_size_bytes is the size of the series index in bytes. |






<a name="banyandb-database-v1-ShardInfo"></a>

### ShardInfo
ShardInfo contains information about a specific shard.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| shard_id | [uint32](#uint32) |  | shard_id is the unique identifier of the shard. |
| data_count | [int64](#int64) |  | data_count is the number of data entries in this shard. |
| data_size_bytes | [int64](#int64) |  | data_size_bytes is the size of data in this shard in bytes. |
| part_count | [int64](#int64) |  | part_count is the number of parts in this shard. |
| inverted_index_info | [InvertedIndexInfo](#banyandb-database-v1-InvertedIndexInfo) |  | inverted_index_info contains information about the inverted index. |
| sidx_info | [SIDXInfo](#banyandb-database-v1-SIDXInfo) |  | sidx_info contains information about sidx. |
| file_part_count | [int64](#int64) |  | file_part_count is the number of file parts (excluding in-memory parts) in this shard. |






<a name="banyandb-database-v1-Snapshot"></a>

### Snapshot



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| catalog | [banyandb.common.v1.Catalog](#banyandb-common-v1-Catalog) |  |  |
| name | [string](#string) |  |  |
| error | [string](#string) |  |  |






<a name="banyandb-database-v1-SnapshotRequest"></a>

### SnapshotRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| groups | [SnapshotRequest.Group](#banyandb-database-v1-SnapshotRequest-Group) | repeated |  |






<a name="banyandb-database-v1-SnapshotRequest-Group"></a>

### SnapshotRequest.Group



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| catalog | [banyandb.common.v1.Catalog](#banyandb-common-v1-Catalog) |  |  |
| group | [string](#string) |  |  |






<a name="banyandb-database-v1-SnapshotResponse"></a>

### SnapshotResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| snapshots | [Snapshot](#banyandb-database-v1-Snapshot) | repeated |  |






<a name="banyandb-database-v1-StreamGroupSchemaStateRequest"></a>

### StreamGroupSchemaStateRequest
StreamGroupSchemaStateRequest asks one node for its schema snapshot. An empty group
requests every group the node caches (each object and trailer is tagged with
its group), so a data-node agent -- which has no group roster of its own --
can collect its whole node in one call.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [string](#string) |  |  |






<a name="banyandb-database-v1-StreamGroupSchemaStateResponse"></a>

### StreamGroupSchemaStateResponse
StreamGroupSchemaStateResponse is the streaming element. Wire-extensible via the oneof so
new event kinds do not break older agents. Per group the server sends one
SchemaRuleTable, then that group&#39;s ObjectSnapshot events, then one
SchemaSnapshotTrailer (clean termination) or a non-EOF status (transport
error).


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| object | [ObjectSnapshot](#banyandb-database-v1-ObjectSnapshot) |  |  |
| trailer | [SchemaSnapshotTrailer](#banyandb-database-v1-SchemaSnapshotTrailer) |  |  |
| rule_table | [SchemaRuleTable](#banyandb-database-v1-SchemaRuleTable) |  |  |






<a name="banyandb-database-v1-StreamRegistryServiceCreateRequest"></a>

### StreamRegistryServiceCreateRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| stream | [Stream](#banyandb-database-v1-Stream) |  |  |






<a name="banyandb-database-v1-StreamRegistryServiceCreateResponse"></a>

### StreamRegistryServiceCreateResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| mod_revision | [int64](#int64) |  |  |






<a name="banyandb-database-v1-StreamRegistryServiceDeleteRequest"></a>

### StreamRegistryServiceDeleteRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  |  |






<a name="banyandb-database-v1-StreamRegistryServiceDeleteResponse"></a>

### StreamRegistryServiceDeleteResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| deleted | [bool](#bool) |  |  |
| delete_time | [int64](#int64) |  | delete_time is the server-assigned tombstone timestamp in unix nanos. |
| mod_revision | [int64](#int64) |  | mod_revision is the schema revision of the tombstone; zero if the server did not record one. |






<a name="banyandb-database-v1-StreamRegistryServiceExistRequest"></a>

### StreamRegistryServiceExistRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  |  |






<a name="banyandb-database-v1-StreamRegistryServiceExistResponse"></a>

### StreamRegistryServiceExistResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| has_group | [bool](#bool) |  |  |
| has_stream | [bool](#bool) |  |  |






<a name="banyandb-database-v1-StreamRegistryServiceGetRequest"></a>

### StreamRegistryServiceGetRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  |  |






<a name="banyandb-database-v1-StreamRegistryServiceGetResponse"></a>

### StreamRegistryServiceGetResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| stream | [Stream](#banyandb-database-v1-Stream) |  |  |






<a name="banyandb-database-v1-StreamRegistryServiceListRequest"></a>

### StreamRegistryServiceListRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [string](#string) |  |  |






<a name="banyandb-database-v1-StreamRegistryServiceListResponse"></a>

### StreamRegistryServiceListResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| stream | [Stream](#banyandb-database-v1-Stream) | repeated |  |






<a name="banyandb-database-v1-StreamRegistryServiceUpdateRequest"></a>

### StreamRegistryServiceUpdateRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| stream | [Stream](#banyandb-database-v1-Stream) |  |  |






<a name="banyandb-database-v1-StreamRegistryServiceUpdateResponse"></a>

### StreamRegistryServiceUpdateResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| mod_revision | [int64](#int64) |  |  |






<a name="banyandb-database-v1-TopNAggregationRegistryServiceCreateRequest"></a>

### TopNAggregationRegistryServiceCreateRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| top_n_aggregation | [TopNAggregation](#banyandb-database-v1-TopNAggregation) |  |  |






<a name="banyandb-database-v1-TopNAggregationRegistryServiceCreateResponse"></a>

### TopNAggregationRegistryServiceCreateResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| mod_revision | [int64](#int64) |  | mod_revision is the schema revision assigned by the server on successful create/update. |






<a name="banyandb-database-v1-TopNAggregationRegistryServiceDeleteRequest"></a>

### TopNAggregationRegistryServiceDeleteRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  |  |






<a name="banyandb-database-v1-TopNAggregationRegistryServiceDeleteResponse"></a>

### TopNAggregationRegistryServiceDeleteResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| deleted | [bool](#bool) |  |  |
| delete_time | [int64](#int64) |  | delete_time is the server-assigned tombstone timestamp in unix nanos. |
| mod_revision | [int64](#int64) |  | mod_revision is the schema revision of the tombstone; zero if the server did not record one. |






<a name="banyandb-database-v1-TopNAggregationRegistryServiceExistRequest"></a>

### TopNAggregationRegistryServiceExistRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  |  |






<a name="banyandb-database-v1-TopNAggregationRegistryServiceExistResponse"></a>

### TopNAggregationRegistryServiceExistResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| has_group | [bool](#bool) |  |  |
| has_top_n_aggregation | [bool](#bool) |  |  |






<a name="banyandb-database-v1-TopNAggregationRegistryServiceGetRequest"></a>

### TopNAggregationRegistryServiceGetRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  |  |






<a name="banyandb-database-v1-TopNAggregationRegistryServiceGetResponse"></a>

### TopNAggregationRegistryServiceGetResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| top_n_aggregation | [TopNAggregation](#banyandb-database-v1-TopNAggregation) |  |  |






<a name="banyandb-database-v1-TopNAggregationRegistryServiceListRequest"></a>

### TopNAggregationRegistryServiceListRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [string](#string) |  |  |






<a name="banyandb-database-v1-TopNAggregationRegistryServiceListResponse"></a>

### TopNAggregationRegistryServiceListResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| top_n_aggregation | [TopNAggregation](#banyandb-database-v1-TopNAggregation) | repeated |  |






<a name="banyandb-database-v1-TopNAggregationRegistryServiceUpdateRequest"></a>

### TopNAggregationRegistryServiceUpdateRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| top_n_aggregation | [TopNAggregation](#banyandb-database-v1-TopNAggregation) |  |  |






<a name="banyandb-database-v1-TopNAggregationRegistryServiceUpdateResponse"></a>

### TopNAggregationRegistryServiceUpdateResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| mod_revision | [int64](#int64) |  | mod_revision is the schema revision assigned by the server on successful create/update. |






<a name="banyandb-database-v1-TraceRegistryServiceCreateRequest"></a>

### TraceRegistryServiceCreateRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| trace | [Trace](#banyandb-database-v1-Trace) |  |  |






<a name="banyandb-database-v1-TraceRegistryServiceCreateResponse"></a>

### TraceRegistryServiceCreateResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| mod_revision | [int64](#int64) |  |  |






<a name="banyandb-database-v1-TraceRegistryServiceDeleteRequest"></a>

### TraceRegistryServiceDeleteRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  |  |






<a name="banyandb-database-v1-TraceRegistryServiceDeleteResponse"></a>

### TraceRegistryServiceDeleteResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| deleted | [bool](#bool) |  |  |
| delete_time | [int64](#int64) |  | delete_time is the server-assigned tombstone timestamp in unix nanos. |
| mod_revision | [int64](#int64) |  | mod_revision is the schema revision of the tombstone; zero if the server did not record one. |






<a name="banyandb-database-v1-TraceRegistryServiceExistRequest"></a>

### TraceRegistryServiceExistRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  |  |






<a name="banyandb-database-v1-TraceRegistryServiceExistResponse"></a>

### TraceRegistryServiceExistResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| has_group | [bool](#bool) |  |  |
| has_trace | [bool](#bool) |  |  |






<a name="banyandb-database-v1-TraceRegistryServiceGetRequest"></a>

### TraceRegistryServiceGetRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  |  |






<a name="banyandb-database-v1-TraceRegistryServiceGetResponse"></a>

### TraceRegistryServiceGetResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| trace | [Trace](#banyandb-database-v1-Trace) |  |  |






<a name="banyandb-database-v1-TraceRegistryServiceListRequest"></a>

### TraceRegistryServiceListRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [string](#string) |  |  |






<a name="banyandb-database-v1-TraceRegistryServiceListResponse"></a>

### TraceRegistryServiceListResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| trace | [Trace](#banyandb-database-v1-Trace) | repeated |  |






<a name="banyandb-database-v1-TraceRegistryServiceUpdateRequest"></a>

### TraceRegistryServiceUpdateRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| trace | [Trace](#banyandb-database-v1-Trace) |  |  |






<a name="banyandb-database-v1-TraceRegistryServiceUpdateResponse"></a>

### TraceRegistryServiceUpdateResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| mod_revision | [int64](#int64) |  |  |





 


<a name="banyandb-database-v1-GroupDeletionTask-Phase"></a>

### GroupDeletionTask.Phase
Phase represents the current phase of the deletion task.

| Name | Number | Description |
| ---- | ------ | ----------- |
| PHASE_UNSPECIFIED | 0 |  |
| PHASE_PENDING | 1 | PHASE_PENDING indicates the task is waiting to start. |
| PHASE_IN_PROGRESS | 2 | PHASE_IN_PROGRESS indicates the task is currently executing. |
| PHASE_COMPLETED | 3 | PHASE_COMPLETED indicates the task has completed successfully. |
| PHASE_FAILED | 4 | PHASE_FAILED indicates the task has failed. |


 

 


<a name="banyandb-database-v1-ClusterStateService"></a>

### ClusterStateService


| Method Name | Request Type | Response Type | Description |
| ----------- | ------------ | ------------- | ------------|
| GetClusterState | [GetClusterStateRequest](#banyandb-database-v1-GetClusterStateRequest) | [GetClusterStateResponse](#banyandb-database-v1-GetClusterStateResponse) |  |


<a name="banyandb-database-v1-GroupRegistryService"></a>

### GroupRegistryService


| Method Name | Request Type | Response Type | Description |
| ----------- | ------------ | ------------- | ------------|
| Create | [GroupRegistryServiceCreateRequest](#banyandb-database-v1-GroupRegistryServiceCreateRequest) | [GroupRegistryServiceCreateResponse](#banyandb-database-v1-GroupRegistryServiceCreateResponse) |  |
| Update | [GroupRegistryServiceUpdateRequest](#banyandb-database-v1-GroupRegistryServiceUpdateRequest) | [GroupRegistryServiceUpdateResponse](#banyandb-database-v1-GroupRegistryServiceUpdateResponse) |  |
| Delete | [GroupRegistryServiceDeleteRequest](#banyandb-database-v1-GroupRegistryServiceDeleteRequest) | [GroupRegistryServiceDeleteResponse](#banyandb-database-v1-GroupRegistryServiceDeleteResponse) | Delete removes a group and all its associated data. Supports dry-run mode to preview what would be deleted. |
| Get | [GroupRegistryServiceGetRequest](#banyandb-database-v1-GroupRegistryServiceGetRequest) | [GroupRegistryServiceGetResponse](#banyandb-database-v1-GroupRegistryServiceGetResponse) |  |
| List | [GroupRegistryServiceListRequest](#banyandb-database-v1-GroupRegistryServiceListRequest) | [GroupRegistryServiceListResponse](#banyandb-database-v1-GroupRegistryServiceListResponse) |  |
| Exist | [GroupRegistryServiceExistRequest](#banyandb-database-v1-GroupRegistryServiceExistRequest) | [GroupRegistryServiceExistResponse](#banyandb-database-v1-GroupRegistryServiceExistResponse) | Exist doesn&#39;t expose an HTTP endpoint. Please use HEAD method to touch Get instead |
| Inspect | [GroupRegistryServiceInspectRequest](#banyandb-database-v1-GroupRegistryServiceInspectRequest) | [GroupRegistryServiceInspectResponse](#banyandb-database-v1-GroupRegistryServiceInspectResponse) | Inspect retrieves detailed information about a group including its schemas, data distribution, and pending operations. |
| Query | [GroupRegistryServiceQueryRequest](#banyandb-database-v1-GroupRegistryServiceQueryRequest) | [GroupRegistryServiceQueryResponse](#banyandb-database-v1-GroupRegistryServiceQueryResponse) | Query retrieves the status of a group deletion task. |


<a name="banyandb-database-v1-IndexRuleBindingRegistryService"></a>

### IndexRuleBindingRegistryService


| Method Name | Request Type | Response Type | Description |
| ----------- | ------------ | ------------- | ------------|
| Create | [IndexRuleBindingRegistryServiceCreateRequest](#banyandb-database-v1-IndexRuleBindingRegistryServiceCreateRequest) | [IndexRuleBindingRegistryServiceCreateResponse](#banyandb-database-v1-IndexRuleBindingRegistryServiceCreateResponse) |  |
| Update | [IndexRuleBindingRegistryServiceUpdateRequest](#banyandb-database-v1-IndexRuleBindingRegistryServiceUpdateRequest) | [IndexRuleBindingRegistryServiceUpdateResponse](#banyandb-database-v1-IndexRuleBindingRegistryServiceUpdateResponse) |  |
| Delete | [IndexRuleBindingRegistryServiceDeleteRequest](#banyandb-database-v1-IndexRuleBindingRegistryServiceDeleteRequest) | [IndexRuleBindingRegistryServiceDeleteResponse](#banyandb-database-v1-IndexRuleBindingRegistryServiceDeleteResponse) |  |
| Get | [IndexRuleBindingRegistryServiceGetRequest](#banyandb-database-v1-IndexRuleBindingRegistryServiceGetRequest) | [IndexRuleBindingRegistryServiceGetResponse](#banyandb-database-v1-IndexRuleBindingRegistryServiceGetResponse) |  |
| List | [IndexRuleBindingRegistryServiceListRequest](#banyandb-database-v1-IndexRuleBindingRegistryServiceListRequest) | [IndexRuleBindingRegistryServiceListResponse](#banyandb-database-v1-IndexRuleBindingRegistryServiceListResponse) |  |
| Exist | [IndexRuleBindingRegistryServiceExistRequest](#banyandb-database-v1-IndexRuleBindingRegistryServiceExistRequest) | [IndexRuleBindingRegistryServiceExistResponse](#banyandb-database-v1-IndexRuleBindingRegistryServiceExistResponse) | Exist doesn&#39;t expose an HTTP endpoint. Please use HEAD method to touch Get instead |


<a name="banyandb-database-v1-IndexRuleRegistryService"></a>

### IndexRuleRegistryService


| Method Name | Request Type | Response Type | Description |
| ----------- | ------------ | ------------- | ------------|
| Create | [IndexRuleRegistryServiceCreateRequest](#banyandb-database-v1-IndexRuleRegistryServiceCreateRequest) | [IndexRuleRegistryServiceCreateResponse](#banyandb-database-v1-IndexRuleRegistryServiceCreateResponse) |  |
| Update | [IndexRuleRegistryServiceUpdateRequest](#banyandb-database-v1-IndexRuleRegistryServiceUpdateRequest) | [IndexRuleRegistryServiceUpdateResponse](#banyandb-database-v1-IndexRuleRegistryServiceUpdateResponse) |  |
| Delete | [IndexRuleRegistryServiceDeleteRequest](#banyandb-database-v1-IndexRuleRegistryServiceDeleteRequest) | [IndexRuleRegistryServiceDeleteResponse](#banyandb-database-v1-IndexRuleRegistryServiceDeleteResponse) |  |
| Get | [IndexRuleRegistryServiceGetRequest](#banyandb-database-v1-IndexRuleRegistryServiceGetRequest) | [IndexRuleRegistryServiceGetResponse](#banyandb-database-v1-IndexRuleRegistryServiceGetResponse) |  |
| List | [IndexRuleRegistryServiceListRequest](#banyandb-database-v1-IndexRuleRegistryServiceListRequest) | [IndexRuleRegistryServiceListResponse](#banyandb-database-v1-IndexRuleRegistryServiceListResponse) |  |
| Exist | [IndexRuleRegistryServiceExistRequest](#banyandb-database-v1-IndexRuleRegistryServiceExistRequest) | [IndexRuleRegistryServiceExistResponse](#banyandb-database-v1-IndexRuleRegistryServiceExistResponse) | Exist doesn&#39;t expose an HTTP endpoint. Please use HEAD method to touch Get instead |


<a name="banyandb-database-v1-MeasureRegistryService"></a>

### MeasureRegistryService


| Method Name | Request Type | Response Type | Description |
| ----------- | ------------ | ------------- | ------------|
| Create | [MeasureRegistryServiceCreateRequest](#banyandb-database-v1-MeasureRegistryServiceCreateRequest) | [MeasureRegistryServiceCreateResponse](#banyandb-database-v1-MeasureRegistryServiceCreateResponse) |  |
| Update | [MeasureRegistryServiceUpdateRequest](#banyandb-database-v1-MeasureRegistryServiceUpdateRequest) | [MeasureRegistryServiceUpdateResponse](#banyandb-database-v1-MeasureRegistryServiceUpdateResponse) |  |
| Delete | [MeasureRegistryServiceDeleteRequest](#banyandb-database-v1-MeasureRegistryServiceDeleteRequest) | [MeasureRegistryServiceDeleteResponse](#banyandb-database-v1-MeasureRegistryServiceDeleteResponse) |  |
| Get | [MeasureRegistryServiceGetRequest](#banyandb-database-v1-MeasureRegistryServiceGetRequest) | [MeasureRegistryServiceGetResponse](#banyandb-database-v1-MeasureRegistryServiceGetResponse) |  |
| List | [MeasureRegistryServiceListRequest](#banyandb-database-v1-MeasureRegistryServiceListRequest) | [MeasureRegistryServiceListResponse](#banyandb-database-v1-MeasureRegistryServiceListResponse) |  |
| Exist | [MeasureRegistryServiceExistRequest](#banyandb-database-v1-MeasureRegistryServiceExistRequest) | [MeasureRegistryServiceExistResponse](#banyandb-database-v1-MeasureRegistryServiceExistResponse) | Exist doesn&#39;t expose an HTTP endpoint. Please use HEAD method to touch Get instead |


<a name="banyandb-database-v1-NodeQueryService"></a>

### NodeQueryService


| Method Name | Request Type | Response Type | Description |
| ----------- | ------------ | ------------- | ------------|
| GetCurrentNode | [GetCurrentNodeRequest](#banyandb-database-v1-GetCurrentNodeRequest) | [GetCurrentNodeResponse](#banyandb-database-v1-GetCurrentNodeResponse) |  |


<a name="banyandb-database-v1-NodeSchemaStateService"></a>

### NodeSchemaStateService
NodeSchemaStateService streams a node&#39;s cached and materialized schema bodies
for one group. FODC&#39;s sidecar agent fingerprints them on receive; the data
path itself ships no fingerprints. Every data node and liaison that owns a
group cache implements it.

| Method Name | Request Type | Response Type | Description |
| ----------- | ------------ | ------------- | ------------|
| StreamGroupSchemaState | [StreamGroupSchemaStateRequest](#banyandb-database-v1-StreamGroupSchemaStateRequest) | [StreamGroupSchemaStateResponse](#banyandb-database-v1-StreamGroupSchemaStateResponse) stream | StreamGroupSchemaState returns this node&#39;s snapshot for one group as a sequence of ObjectSnapshot events terminated by one SchemaSnapshotTrailer. The server snapshots its cache under a read lock, then streams from that consistent view without holding the lock for the network round-trip; the trailer&#39;s object_count lets the agent detect a torn read.

An empty stream (zero object events, just the trailer) is a normal termination: the agent reads it as &#34;this node does not cache this group&#34;, never as an error. |


<a name="banyandb-database-v1-PropertyRegistryService"></a>

### PropertyRegistryService


| Method Name | Request Type | Response Type | Description |
| ----------- | ------------ | ------------- | ------------|
| Create | [PropertyRegistryServiceCreateRequest](#banyandb-database-v1-PropertyRegistryServiceCreateRequest) | [PropertyRegistryServiceCreateResponse](#banyandb-database-v1-PropertyRegistryServiceCreateResponse) |  |
| Update | [PropertyRegistryServiceUpdateRequest](#banyandb-database-v1-PropertyRegistryServiceUpdateRequest) | [PropertyRegistryServiceUpdateResponse](#banyandb-database-v1-PropertyRegistryServiceUpdateResponse) |  |
| Delete | [PropertyRegistryServiceDeleteRequest](#banyandb-database-v1-PropertyRegistryServiceDeleteRequest) | [PropertyRegistryServiceDeleteResponse](#banyandb-database-v1-PropertyRegistryServiceDeleteResponse) |  |
| Get | [PropertyRegistryServiceGetRequest](#banyandb-database-v1-PropertyRegistryServiceGetRequest) | [PropertyRegistryServiceGetResponse](#banyandb-database-v1-PropertyRegistryServiceGetResponse) |  |
| List | [PropertyRegistryServiceListRequest](#banyandb-database-v1-PropertyRegistryServiceListRequest) | [PropertyRegistryServiceListResponse](#banyandb-database-v1-PropertyRegistryServiceListResponse) |  |
| Exist | [PropertyRegistryServiceExistRequest](#banyandb-database-v1-PropertyRegistryServiceExistRequest) | [PropertyRegistryServiceExistResponse](#banyandb-database-v1-PropertyRegistryServiceExistResponse) | Exist doesn&#39;t expose an HTTP endpoint. Please use HEAD method to touch Get instead |


<a name="banyandb-database-v1-SnapshotService"></a>

### SnapshotService


| Method Name | Request Type | Response Type | Description |
| ----------- | ------------ | ------------- | ------------|
| Snapshot | [SnapshotRequest](#banyandb-database-v1-SnapshotRequest) | [SnapshotResponse](#banyandb-database-v1-SnapshotResponse) |  |


<a name="banyandb-database-v1-StreamRegistryService"></a>

### StreamRegistryService


| Method Name | Request Type | Response Type | Description |
| ----------- | ------------ | ------------- | ------------|
| Create | [StreamRegistryServiceCreateRequest](#banyandb-database-v1-StreamRegistryServiceCreateRequest) | [StreamRegistryServiceCreateResponse](#banyandb-database-v1-StreamRegistryServiceCreateResponse) |  |
| Update | [StreamRegistryServiceUpdateRequest](#banyandb-database-v1-StreamRegistryServiceUpdateRequest) | [StreamRegistryServiceUpdateResponse](#banyandb-database-v1-StreamRegistryServiceUpdateResponse) |  |
| Delete | [StreamRegistryServiceDeleteRequest](#banyandb-database-v1-StreamRegistryServiceDeleteRequest) | [StreamRegistryServiceDeleteResponse](#banyandb-database-v1-StreamRegistryServiceDeleteResponse) |  |
| Get | [StreamRegistryServiceGetRequest](#banyandb-database-v1-StreamRegistryServiceGetRequest) | [StreamRegistryServiceGetResponse](#banyandb-database-v1-StreamRegistryServiceGetResponse) |  |
| List | [StreamRegistryServiceListRequest](#banyandb-database-v1-StreamRegistryServiceListRequest) | [StreamRegistryServiceListResponse](#banyandb-database-v1-StreamRegistryServiceListResponse) |  |
| Exist | [StreamRegistryServiceExistRequest](#banyandb-database-v1-StreamRegistryServiceExistRequest) | [StreamRegistryServiceExistResponse](#banyandb-database-v1-StreamRegistryServiceExistResponse) | Exist doesn&#39;t expose an HTTP endpoint. Please use HEAD method to touch Get instead |


<a name="banyandb-database-v1-TopNAggregationRegistryService"></a>

### TopNAggregationRegistryService


| Method Name | Request Type | Response Type | Description |
| ----------- | ------------ | ------------- | ------------|
| Create | [TopNAggregationRegistryServiceCreateRequest](#banyandb-database-v1-TopNAggregationRegistryServiceCreateRequest) | [TopNAggregationRegistryServiceCreateResponse](#banyandb-database-v1-TopNAggregationRegistryServiceCreateResponse) |  |
| Update | [TopNAggregationRegistryServiceUpdateRequest](#banyandb-database-v1-TopNAggregationRegistryServiceUpdateRequest) | [TopNAggregationRegistryServiceUpdateResponse](#banyandb-database-v1-TopNAggregationRegistryServiceUpdateResponse) |  |
| Delete | [TopNAggregationRegistryServiceDeleteRequest](#banyandb-database-v1-TopNAggregationRegistryServiceDeleteRequest) | [TopNAggregationRegistryServiceDeleteResponse](#banyandb-database-v1-TopNAggregationRegistryServiceDeleteResponse) |  |
| Get | [TopNAggregationRegistryServiceGetRequest](#banyandb-database-v1-TopNAggregationRegistryServiceGetRequest) | [TopNAggregationRegistryServiceGetResponse](#banyandb-database-v1-TopNAggregationRegistryServiceGetResponse) |  |
| List | [TopNAggregationRegistryServiceListRequest](#banyandb-database-v1-TopNAggregationRegistryServiceListRequest) | [TopNAggregationRegistryServiceListResponse](#banyandb-database-v1-TopNAggregationRegistryServiceListResponse) |  |
| Exist | [TopNAggregationRegistryServiceExistRequest](#banyandb-database-v1-TopNAggregationRegistryServiceExistRequest) | [TopNAggregationRegistryServiceExistResponse](#banyandb-database-v1-TopNAggregationRegistryServiceExistResponse) | Exist doesn&#39;t expose an HTTP endpoint. Please use HEAD method to touch Get instead |


<a name="banyandb-database-v1-TraceRegistryService"></a>

### TraceRegistryService


| Method Name | Request Type | Response Type | Description |
| ----------- | ------------ | ------------- | ------------|
| Create | [TraceRegistryServiceCreateRequest](#banyandb-database-v1-TraceRegistryServiceCreateRequest) | [TraceRegistryServiceCreateResponse](#banyandb-database-v1-TraceRegistryServiceCreateResponse) |  |
| Update | [TraceRegistryServiceUpdateRequest](#banyandb-database-v1-TraceRegistryServiceUpdateRequest) | [TraceRegistryServiceUpdateResponse](#banyandb-database-v1-TraceRegistryServiceUpdateResponse) |  |
| Delete | [TraceRegistryServiceDeleteRequest](#banyandb-database-v1-TraceRegistryServiceDeleteRequest) | [TraceRegistryServiceDeleteResponse](#banyandb-database-v1-TraceRegistryServiceDeleteResponse) |  |
| Get | [TraceRegistryServiceGetRequest](#banyandb-database-v1-TraceRegistryServiceGetRequest) | [TraceRegistryServiceGetResponse](#banyandb-database-v1-TraceRegistryServiceGetResponse) |  |
| List | [TraceRegistryServiceListRequest](#banyandb-database-v1-TraceRegistryServiceListRequest) | [TraceRegistryServiceListResponse](#banyandb-database-v1-TraceRegistryServiceListResponse) |  |
| Exist | [TraceRegistryServiceExistRequest](#banyandb-database-v1-TraceRegistryServiceExistRequest) | [TraceRegistryServiceExistResponse](#banyandb-database-v1-TraceRegistryServiceExistResponse) | Exist doesn&#39;t expose an HTTP endpoint. Please use HEAD method to touch Get instead |

 



<a name="banyandb_fodc_v1_rpc-proto"></a>
<p align="right"><a href="#top">Top</a></p>

## banyandb/fodc/v1/rpc.proto



<a name="banyandb-fodc-v1-Call"></a>

### Call



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| id | [string](#string) |  |  |
| target | [string](#string) |  |  |
| source | [string](#string) |  |  |






<a name="banyandb-fodc-v1-CrashBreadcrumb"></a>

### CrashBreadcrumb



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| time | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  |  |
| stage | [string](#string) |  |  |
| component | [string](#string) |  |  |
| fields | [CrashBreadcrumb.FieldsEntry](#banyandb-fodc-v1-CrashBreadcrumb-FieldsEntry) | repeated |  |






<a name="banyandb-fodc-v1-CrashBreadcrumb-FieldsEntry"></a>

### CrashBreadcrumb.FieldsEntry



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| key | [string](#string) |  |  |
| value | [string](#string) |  |  |






<a name="banyandb-fodc-v1-CrashPanicRecord"></a>

### CrashPanicRecord



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| occurred_at | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  |  |
| component | [string](#string) |  |  |
| panic_value | [string](#string) |  |  |
| recovered | [bool](#bool) |  |  |
| goroutine_stack | [string](#string) |  |  |
| breadcrumbs | [CrashBreadcrumb](#banyandb-fodc-v1-CrashBreadcrumb) | repeated |  |
| process_metadata | [CrashPanicRecord.ProcessMetadataEntry](#banyandb-fodc-v1-CrashPanicRecord-ProcessMetadataEntry) | repeated |  |






<a name="banyandb-fodc-v1-CrashPanicRecord-ProcessMetadataEntry"></a>

### CrashPanicRecord.ProcessMetadataEntry



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| key | [string](#string) |  |  |
| value | [string](#string) |  |  |






<a name="banyandb-fodc-v1-FetchPressureProfile"></a>

### FetchPressureProfile



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| request_id | [string](#string) |  | proxy-generated per fetch; echoed back in every PressureProfileChunk to correlate |
| profile_id | [string](#string) |  |  |
| type | [string](#string) |  | &#34;heap&#34; | &#34;goroutine&#34; |
| filepath | [string](#string) |  | the absolute path the agent reported in PressureProfileInfo.filepath; agent opens it AFTER validating it is within --pressure-profiler-dir |






<a name="banyandb-fodc-v1-GroupLifecycleInfo"></a>

### GroupLifecycleInfo



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| name | [string](#string) |  |  |
| catalog | [string](#string) |  |  |
| resource_opts | [banyandb.common.v1.ResourceOpts](#banyandb-common-v1-ResourceOpts) |  |  |
| data_info | [banyandb.database.v1.DataInfo](#banyandb-database-v1-DataInfo) | repeated |  |
| errors | [string](#string) | repeated | errors lists every failure observed while collecting data_info for this group: top-level CollectDataInfo failures (GetGroup, missing collector, dial failure -- prefixed &#34;top-level: &#34;) and per-node broadcast failures (prefixed &#34;future error: &#34;, &#34;node error: &#34;, &#34;broadcast failed: &#34;). Combined with len(data_info), consumers can tell the following four states apart: - data_info empty &amp;&amp; errors empty -&gt; no nodes reported (group inactive) - data_info empty &amp;&amp; errors non-empty -&gt; total failure - data_info non-empty &amp;&amp; errors empty -&gt; full success - data_info non-empty &amp;&amp; errors non-empty -&gt; partial failure |
| schema_consistency | [SchemaConsistency](#banyandb-fodc-v1-SchemaConsistency) |  | schema_consistency is the verdict on whether this group&#39;s schema agrees across the registry, every node&#39;s cache, and every node&#39;s runtime. Each node&#39;s fingerprints (data and liaison) live in schema_consistency.objects. |






<a name="banyandb-fodc-v1-InspectAllRequest"></a>

### InspectAllRequest







<a name="banyandb-fodc-v1-InspectAllResponse"></a>

### InspectAllResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| groups | [GroupLifecycleInfo](#banyandb-fodc-v1-GroupLifecycleInfo) | repeated |  |






<a name="banyandb-fodc-v1-LifecycleData"></a>

### LifecycleData



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| reports | [LifecycleReport](#banyandb-fodc-v1-LifecycleReport) | repeated |  |
| groups | [GroupLifecycleInfo](#banyandb-fodc-v1-GroupLifecycleInfo) | repeated |  |






<a name="banyandb-fodc-v1-LifecycleReport"></a>

### LifecycleReport



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| filename | [string](#string) |  |  |
| report_json | [string](#string) |  |  |






<a name="banyandb-fodc-v1-ListComplete"></a>

### ListComplete
Agent -&gt; Proxy: sent once after all records for a ListProfiles request have been
streamed (including the zero-record case), so the proxy knows the agent is done
without waiting out a fixed window.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| request_id | [string](#string) |  | echoes ListProfiles.request_id |






<a name="banyandb-fodc-v1-ListProfiles"></a>

### ListProfiles
Proxy -&gt; Agent: stream all capture-event metadata for this request id.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| request_id | [string](#string) |  | proxy-generated per list; echoed back in ListComplete to correlate |






<a name="banyandb-fodc-v1-Metric"></a>

### Metric



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| name | [string](#string) |  |  |
| labels | [Metric.LabelsEntry](#banyandb-fodc-v1-Metric-LabelsEntry) | repeated |  |
| value | [double](#double) |  |  |
| description | [string](#string) |  |  |
| timestamp | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  |  |
| type | [MetricType](#banyandb-fodc-v1-MetricType) |  |  |






<a name="banyandb-fodc-v1-Metric-LabelsEntry"></a>

### Metric.LabelsEntry



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| key | [string](#string) |  |  |
| value | [string](#string) |  |  |






<a name="banyandb-fodc-v1-NodeFingerprint"></a>

### NodeFingerprint
NodeFingerprint is one node&#39;s cache/runtime fingerprints for a single object.
Only the node id is carried; full node info lives in DataInfo/LiaisonInfo.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| node | [string](#string) |  |  |
| cache_fingerprint | [uint64](#uint64) |  |  |
| runtime_fingerprint | [uint64](#uint64) |  |  |






<a name="banyandb-fodc-v1-ObjectConsistency"></a>

### ObjectConsistency
ObjectConsistency is one schema object&#39;s fingerprints across all layers: the
registry truth plus every node that reported it.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| kind | [string](#string) |  | kind is schema.Kind.String(). |
| name | [string](#string) |  |  |
| registry_fingerprint | [uint64](#uint64) |  | registry_fingerprint is the registry truth; zero when the object exists only on nodes (an orphan) and not in the registry. |
| node_fingerprints | [NodeFingerprint](#banyandb-fodc-v1-NodeFingerprint) | repeated |  |






<a name="banyandb-fodc-v1-PressureProfileChunk"></a>

### PressureProfileChunk
One slice of a profile&#39;s bytes during download.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| request_id | [string](#string) |  | echoes FetchPressureProfile.request_id -- correlates this chunk stream to its fetch |
| profile_id | [string](#string) |  |  |
| type | [string](#string) |  | &#34;heap&#34; | &#34;goroutine&#34; |
| data | [bytes](#bytes) |  | a bounded slice (e.g. &lt;= 1MB) |
| last | [bool](#bool) |  | true on the final chunk |
| error | [string](#string) |  | non-empty if the file cannot be served (e.g. evicted / not found) |






<a name="banyandb-fodc-v1-PressureProfileInfo"></a>

### PressureProfileInfo
One pprof profile inside a capture event (metadata only, no bytes).


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| type | [string](#string) |  | &#34;heap&#34; | &#34;goroutine&#34; |
| filename | [string](#string) |  | base name, e.g. &#34;heap.pprof&#34; |
| filepath | [string](#string) |  | absolute path on the agent&#39;s disk, e.g. /tmp/pressure-profiles/20260627T101112.000000000Z/heap.pprof |
| format | [string](#string) |  | &#34;pprof&#34; (gzip-compressed protobuf) |
| size_bytes | [int64](#int64) |  | on-disk size |






<a name="banyandb-fodc-v1-PressureProfileRecord"></a>

### PressureProfileRecord
Metadata for one capture event (no bytes). pod/role are NOT carried here:
the proxy enriches them from the registered AgentIdentity, same as crash.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| profile_id | [string](#string) |  | = event directory name (UTC ns timestamp) |
| captured_at | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  |  |
| source_endpoint | [string](#string) |  | pprof endpoint pulled, e.g. http://localhost:6060 |
| rss_bytes | [uint64](#uint64) |  | RSS at trigger (process_resident_memory_bytes); top-N sort key |
| cgroup_limit_bytes | [uint64](#uint64) |  | cgroup memory.max |
| trigger_percent | [uint32](#uint32) |  | configured threshold percent (e.g. 75) |
| threshold_bytes | [uint64](#uint64) |  | cgroup_limit_bytes * trigger_percent / 100 |
| profiles | [PressureProfileInfo](#banyandb-fodc-v1-PressureProfileInfo) | repeated |  |






<a name="banyandb-fodc-v1-RegisterAgentRequest"></a>

### RegisterAgentRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| node_role | [string](#string) |  |  |
| labels | [RegisterAgentRequest.LabelsEntry](#banyandb-fodc-v1-RegisterAgentRequest-LabelsEntry) | repeated |  |
| pod_name | [string](#string) |  |  |
| container_names | [string](#string) | repeated |  |






<a name="banyandb-fodc-v1-RegisterAgentRequest-LabelsEntry"></a>

### RegisterAgentRequest.LabelsEntry



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| key | [string](#string) |  |  |
| value | [string](#string) |  |  |






<a name="banyandb-fodc-v1-RegisterAgentResponse"></a>

### RegisterAgentResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| success | [bool](#bool) |  |  |
| message | [string](#string) |  |  |
| heartbeat_interval_seconds | [int64](#int64) |  |  |
| agent_id | [string](#string) |  |  |






<a name="banyandb-fodc-v1-SchemaConsistency"></a>

### SchemaConsistency
SchemaConsistency is the single, self-contained schema layer: it holds the
verdict plus every object&#39;s fingerprints across all three layers -- registry
truth, and each node&#39;s cache and runtime -- so DataInfo/LiaisonInfo carry no
schema of their own.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| status | [ConsistencyStatus](#banyandb-fodc-v1-ConsistencyStatus) |  |  |
| objects | [ObjectConsistency](#banyandb-fodc-v1-ObjectConsistency) | repeated | objects lists every schema object in the group exactly once, pairing its registry-truth fingerprint with each node&#39;s cache/runtime fingerprints. |
| issues | [SchemaIssue](#banyandb-fodc-v1-SchemaIssue) | repeated |  |






<a name="banyandb-fodc-v1-SchemaIssue"></a>

### SchemaIssue
SchemaIssue is one object-on-one-node disagreement. Fingerprint values are not
repeated here; look them up in SchemaConsistency.objects by kind&#43;name (the
registry truth and that node&#39;s cache/runtime).


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| kind | [string](#string) |  | kind is schema.Kind.String(). |
| name | [string](#string) |  |  |
| node | [string](#string) |  | node is the node id the disagreement was observed on. |
| type | [SchemaIssueType](#banyandb-fodc-v1-SchemaIssueType) |  |  |






<a name="banyandb-fodc-v1-SchemaObjectFingerprint"></a>

### SchemaObjectFingerprint



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| kind | [string](#string) |  | kind is schema.Kind.String(), matching ObjectConsistency.kind. |
| name | [string](#string) |  |  |
| fingerprint | [uint64](#uint64) |  |  |






<a name="banyandb-fodc-v1-SchemaRegistryGroup"></a>

### SchemaRegistryGroup
SchemaRegistryGroup carries one group&#39;s authoritative registry fingerprints.
The agent computes the fingerprints so the wire carries only uint64 digests,
never raw schema bodies; a group&#39;s objects may arrive across several chunks
that share a group name, which the proxy merges.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [string](#string) |  |  |
| objects | [SchemaObjectFingerprint](#banyandb-fodc-v1-SchemaObjectFingerprint) | repeated |  |
| error | [string](#string) |  | error is set when this group&#39;s registry read failed; its objects are then omitted and the group degrades to UNKNOWN with this reason attached. As a special case, an empty group name with error set is the agent&#39;s fatal whole-read failure, which the proxy surfaces across every group. |






<a name="banyandb-fodc-v1-StreamClusterTopologyRequest"></a>

### StreamClusterTopologyRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| timestamp | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  |  |
| topology | [Topology](#banyandb-fodc-v1-Topology) |  |  |






<a name="banyandb-fodc-v1-StreamClusterTopologyResponse"></a>

### StreamClusterTopologyResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| request_topology | [bool](#bool) |  | Request topology from agent |






<a name="banyandb-fodc-v1-StreamCrashDiagnosticsRequest"></a>

### StreamCrashDiagnosticsRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| fetched_at | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  |  |
| source_endpoint | [string](#string) |  |  |
| artifact_dir | [string](#string) |  |  |
| panic_record | [CrashPanicRecord](#banyandb-fodc-v1-CrashPanicRecord) |  |  |
| files | [string](#string) | repeated |  |






<a name="banyandb-fodc-v1-StreamCrashDiagnosticsResponse"></a>

### StreamCrashDiagnosticsResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| request_diagnostics | [bool](#bool) |  | Request crash diagnostics from agent |






<a name="banyandb-fodc-v1-StreamLifecycleRequest"></a>

### StreamLifecycleRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| timestamp | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  |  |
| pod_name | [string](#string) |  |  |
| lifecycle_data | [LifecycleData](#banyandb-fodc-v1-LifecycleData) |  |  |






<a name="banyandb-fodc-v1-StreamLifecycleResponse"></a>

### StreamLifecycleResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| request_lifecycle | [bool](#bool) |  |  |






<a name="banyandb-fodc-v1-StreamMetricsRequest"></a>

### StreamMetricsRequest
StreamMetricsRequest carries one agent&#39;s reply to a metrics request. A reply
too large for one gRPC message is split into several requests: every chunk
but the last sets has_more, and the proxy merges them before using the reply.
A sender that never sets has_more sends each reply as a single message.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metrics | [Metric](#banyandb-fodc-v1-Metric) | repeated |  |
| timestamp | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  |  |
| has_more | [bool](#bool) |  | has_more is true when further chunks of the same reply follow. |






<a name="banyandb-fodc-v1-StreamMetricsResponse"></a>

### StreamMetricsResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| start_time | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  | Optional start time for time window |
| end_time | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  | Optional end time for time window |






<a name="banyandb-fodc-v1-StreamPressureProfilesRequest"></a>

### StreamPressureProfilesRequest
Agent -&gt; Proxy: either a metadata record (answer to list_profiles) or a byte
chunk (answer to fetch_profile).


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| record | [PressureProfileRecord](#banyandb-fodc-v1-PressureProfileRecord) |  |  |
| list_complete | [ListComplete](#banyandb-fodc-v1-ListComplete) |  |  |
| chunk | [PressureProfileChunk](#banyandb-fodc-v1-PressureProfileChunk) |  |  |






<a name="banyandb-fodc-v1-StreamPressureProfilesResponse"></a>

### StreamPressureProfilesResponse
Proxy -&gt; Agent: either &#34;stream all your metadata&#34; or &#34;stream one profile&#39;s bytes&#34;.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| list_profiles | [ListProfiles](#banyandb-fodc-v1-ListProfiles) |  |  |
| fetch_profile | [FetchPressureProfile](#banyandb-fodc-v1-FetchPressureProfile) |  |  |






<a name="banyandb-fodc-v1-StreamSchemaRegistryRequest"></a>

### StreamSchemaRegistryRequest
StreamSchemaRegistryRequest is one message of the selected agent&#39;s streamed
reply to a request_registry command. A group&#39;s objects are split across
messages so no single message carries a whole (potentially large) group; the
proxy merges chunks that share a group name. The agent ends the round with a
final message that has done set, which is how the proxy knows to stop waiting.
A group whose own read failed rides on SchemaRegistryGroup.error; a fatal
whole-read failure (e.g. the local registry endpoint was unreachable) is a
single group chunk with an empty group name carrying the error.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [SchemaRegistryGroup](#banyandb-fodc-v1-SchemaRegistryGroup) |  | group carries a chunk of one group&#39;s registry fingerprints; unset on the final message. Chunks that share a group name are merged by the proxy. |
| done | [bool](#bool) |  | done marks the last message of the round; no group messages follow it. |






<a name="banyandb-fodc-v1-StreamSchemaRegistryResponse"></a>

### StreamSchemaRegistryResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| request_registry | [bool](#bool) |  | Proxy asks the selected agent to read and report the registry fingerprints. |






<a name="banyandb-fodc-v1-Topology"></a>

### Topology



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| nodes | [banyandb.database.v1.Node](#banyandb-database-v1-Node) | repeated |  |
| calls | [Call](#banyandb-fodc-v1-Call) | repeated |  |





 


<a name="banyandb-fodc-v1-ConsistencyStatus"></a>

### ConsistencyStatus
ConsistencyStatus is the group-level rollup.

| Name | Number | Description |
| ---- | ------ | ----------- |
| CONSISTENCY_STATUS_UNSPECIFIED | 0 |  |
| CONSISTENCY_STATUS_CONSISTENT | 1 |  |
| CONSISTENCY_STATUS_INCONSISTENT | 2 |  |
| CONSISTENCY_STATUS_UNKNOWN | 3 | Collection was incomplete, or a disagreement has not yet persisted long enough to be reported. |



<a name="banyandb-fodc-v1-MetricType"></a>

### MetricType
MetricType represents the Prometheus metric type.

| Name | Number | Description |
| ---- | ------ | ----------- |
| METRIC_TYPE_UNSPECIFIED | 0 |  |
| METRIC_TYPE_GAUGE | 1 |  |
| METRIC_TYPE_COUNTER | 2 |  |
| METRIC_TYPE_HISTOGRAM | 3 |  |
| METRIC_TYPE_SUMMARY | 4 |  |
| METRIC_TYPE_UNTYPED | 5 |  |



<a name="banyandb-fodc-v1-SchemaIssueType"></a>

### SchemaIssueType
SchemaIssueType names which layer boundary the disagreement sits on.

| Name | Number | Description |
| ---- | ------ | ----------- |
| SCHEMA_ISSUE_TYPE_UNSPECIFIED | 0 |  |
| SCHEMA_ISSUE_TYPE_MISSING_IN_CACHE | 1 | Registry has it, the node&#39;s cache does not. A frequent root cause is the node silently rejecting the schema; grep the node log for &#34;is ignored&#34;. |
| SCHEMA_ISSUE_TYPE_ORPHAN | 2 | The node holds it but the registry does not. |
| SCHEMA_ISSUE_TYPE_CACHE_STALE | 3 | Registry and cache disagree: the watch is behind. |
| SCHEMA_ISSUE_TYPE_RUNTIME_NOT_APPLIED | 4 | Cache and runtime disagree: the derived index was never reapplied. |


 

 


<a name="banyandb-fodc-v1-FODCService"></a>

### FODCService


| Method Name | Request Type | Response Type | Description |
| ----------- | ------------ | ------------- | ------------|
| RegisterAgent | [RegisterAgentRequest](#banyandb-fodc-v1-RegisterAgentRequest) stream | [RegisterAgentResponse](#banyandb-fodc-v1-RegisterAgentResponse) stream | Bi-directional stream for agent registration and heartbeat |
| StreamMetrics | [StreamMetricsRequest](#banyandb-fodc-v1-StreamMetricsRequest) stream | [StreamMetricsResponse](#banyandb-fodc-v1-StreamMetricsResponse) stream | Bi-directional stream for metrics Agent sends StreamMetricsRequest (metrics data), Proxy sends StreamMetricsResponse (metrics requests) |
| StreamClusterTopology | [StreamClusterTopologyRequest](#banyandb-fodc-v1-StreamClusterTopologyRequest) stream | [StreamClusterTopologyResponse](#banyandb-fodc-v1-StreamClusterTopologyResponse) stream | Bi-directional stream for cluster topology |
| StreamLifecycle | [StreamLifecycleRequest](#banyandb-fodc-v1-StreamLifecycleRequest) stream | [StreamLifecycleResponse](#banyandb-fodc-v1-StreamLifecycleResponse) stream | Bi-directional stream for lifecycle data |
| StreamCrashDiagnostics | [StreamCrashDiagnosticsRequest](#banyandb-fodc-v1-StreamCrashDiagnosticsRequest) stream | [StreamCrashDiagnosticsResponse](#banyandb-fodc-v1-StreamCrashDiagnosticsResponse) stream | Bi-directional stream for crash diagnostics Agent sends StreamCrashDiagnosticsRequest (panic collections), Proxy sends StreamCrashDiagnosticsResponse (requests) |
| StreamPressureProfiles | [StreamPressureProfilesRequest](#banyandb-fodc-v1-StreamPressureProfilesRequest) stream | [StreamPressureProfilesResponse](#banyandb-fodc-v1-StreamPressureProfilesResponse) stream | Bi-directional stream for memory-pressure pprof profiles. Proxy drives via StreamPressureProfilesResponse (list metadata, or fetch one profile&#39;s bytes); agent replies with StreamPressureProfilesRequest (metadata records, or binary chunks). |
| StreamSchemaRegistry | [StreamSchemaRegistryRequest](#banyandb-fodc-v1-StreamSchemaRegistryRequest) stream | [StreamSchemaRegistryResponse](#banyandb-fodc-v1-StreamSchemaRegistryResponse) stream | Bi-directional stream for the authoritative schema registry fingerprint. The Proxy picks one schema-serving (liaison) agent by role and drives it via StreamSchemaRegistryResponse (request_registry); that one agent reads the authoritative registry from its local node and replies with StreamSchemaRegistryRequest (the fingerprints). Only the selected agent is ever asked, so the registry is read once per collection, not once per node. |


<a name="banyandb-fodc-v1-GroupLifecycleService"></a>

### GroupLifecycleService
GroupLifecycleService provides group lifecycle information from liaison nodes.
Registered on the internal gRPC server so FODC agent can access it.

| Method Name | Request Type | Response Type | Description |
| ----------- | ------------ | ------------- | ------------|
| InspectAll | [InspectAllRequest](#banyandb-fodc-v1-InspectAllRequest) | [InspectAllResponse](#banyandb-fodc-v1-InspectAllResponse) | InspectAll lists all groups and returns their full lifecycle info in one call. |

 



<a name="banyandb_measure_v1_write-proto"></a>
<p align="right"><a href="#top">Top</a></p>

## banyandb/measure/v1/write.proto



<a name="banyandb-measure-v1-DataPointSpec"></a>

### DataPointSpec
DataPointSpec defines the specification of a data point.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| tag_family_spec | [TagFamilySpec](#banyandb-measure-v1-TagFamilySpec) | repeated | the tag family specification |
| field_names | [string](#string) | repeated | the field names |






<a name="banyandb-measure-v1-DataPointValue"></a>

### DataPointValue
DataPointValue is the data point for writing. It only contains values.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| timestamp | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  | timestamp is in the timeunit of milliseconds. |
| tag_families | [banyandb.model.v1.TagFamilyForWrite](#banyandb-model-v1-TagFamilyForWrite) | repeated | the order of tag_families&#39; items match DataPointSpec |
| fields | [banyandb.model.v1.FieldValue](#banyandb-model-v1-FieldValue) | repeated | the order of fields match DataPointSpec |
| version | [int64](#int64) |  | the version of the data point |






<a name="banyandb-measure-v1-InternalWriteRequest"></a>

### InternalWriteRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| shard_id | [uint32](#uint32) |  |  |
| entity_values | [banyandb.model.v1.TagValue](#banyandb-model-v1-TagValue) | repeated |  |
| request | [WriteRequest](#banyandb-measure-v1-WriteRequest) |  |  |






<a name="banyandb-measure-v1-TagFamilySpec"></a>

### TagFamilySpec
TagFamilySpec defines the specification of a tag family.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| name | [string](#string) |  | name of the tag family |
| tag_names | [string](#string) | repeated | names of tags in the tag family |






<a name="banyandb-measure-v1-WriteRequest"></a>

### WriteRequest
WriteRequest is the request contract for write


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  | the metadata is required only for the first request of gRPC stream. |
| data_point | [DataPointValue](#banyandb-measure-v1-DataPointValue) |  | the data_point is required. |
| message_id | [uint64](#uint64) |  | the message_id is required. |
| data_point_spec | [DataPointSpec](#banyandb-measure-v1-DataPointSpec) |  | the data point specification. If this is not set with the indicated metadata, use the schema definition. If this is not set, use the existing spec declaration from previous requests in the current gRPC stream. |






<a name="banyandb-measure-v1-WriteResponse"></a>

### WriteResponse
WriteResponse is the response contract for write


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| message_id | [uint64](#uint64) |  | the message_id from request. |
| status | [string](#string) |  | status indicates the request processing result |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  | the metadata from request when request fails |
| status_code | [banyandb.model.v1.Status](#banyandb-model-v1-Status) |  | status_code is the typed form of status. New clients should read it. |
| retry_after_ms | [uint32](#uint32) |  | retry_after_ms, when non-zero, asks the client to pause sending for that long. It rides on an acknowledgement and does not change that acknowledgement&#39;s status. |





 

 

 

 



<a name="banyandb_measure_v1_rpc-proto"></a>
<p align="right"><a href="#top">Top</a></p>

## banyandb/measure/v1/rpc.proto



<a name="banyandb-measure-v1-DeleteExpiredSegmentsRequest"></a>

### DeleteExpiredSegmentsRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [string](#string) |  |  |
| segment_suffixes | [string](#string) | repeated |  |






<a name="banyandb-measure-v1-DeleteExpiredSegmentsResponse"></a>

### DeleteExpiredSegmentsResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| deleted | [int64](#int64) |  |  |





 

 

 


<a name="banyandb-measure-v1-MeasureService"></a>

### MeasureService


| Method Name | Request Type | Response Type | Description |
| ----------- | ------------ | ------------- | ------------|
| Query | [QueryRequest](#banyandb-measure-v1-QueryRequest) | [QueryResponse](#banyandb-measure-v1-QueryResponse) |  |
| StreamQuery | [StreamQueryRequest](#banyandb-measure-v1-StreamQueryRequest) | [StreamQueryResponse](#banyandb-measure-v1-StreamQueryResponse) stream | StreamQuery runs the same query as Query and returns the data points as they are produced. |
| InternalQuery | [InternalQueryRequest](#banyandb-measure-v1-InternalQueryRequest) | [InternalQueryResponse](#banyandb-measure-v1-InternalQueryResponse) | InternalQuery is used for internal distributed query between liaison and data nodes. Returns InternalQueryResponse with shard information for proper deduplication. |
| Write | [WriteRequest](#banyandb-measure-v1-WriteRequest) stream | [WriteResponse](#banyandb-measure-v1-WriteResponse) stream |  |
| TopN | [TopNRequest](#banyandb-measure-v1-TopNRequest) | [TopNResponse](#banyandb-measure-v1-TopNResponse) |  |
| DeleteExpiredSegments | [DeleteExpiredSegmentsRequest](#banyandb-measure-v1-DeleteExpiredSegmentsRequest) | [DeleteExpiredSegmentsResponse](#banyandb-measure-v1-DeleteExpiredSegmentsResponse) |  |

 



<a name="banyandb_pipeline_v1_trace_pipeline-proto"></a>
<p align="right"><a href="#top">Top</a></p>

## banyandb/pipeline/v1/trace_pipeline.proto



<a name="banyandb-pipeline-v1-TracePipelineRegistryServiceCreateRequest"></a>

### TracePipelineRegistryServiceCreateRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| trace_pipeline_config | [banyandb.common.v1.TracePipelineConfig](#banyandb-common-v1-TracePipelineConfig) |  |  |






<a name="banyandb-pipeline-v1-TracePipelineRegistryServiceCreateResponse"></a>

### TracePipelineRegistryServiceCreateResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| mod_revision | [int64](#int64) |  |  |






<a name="banyandb-pipeline-v1-TracePipelineRegistryServiceDeleteRequest"></a>

### TracePipelineRegistryServiceDeleteRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  |  |






<a name="banyandb-pipeline-v1-TracePipelineRegistryServiceDeleteResponse"></a>

### TracePipelineRegistryServiceDeleteResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| deleted | [bool](#bool) |  |  |
| delete_time | [int64](#int64) |  | delete_time is the server-assigned tombstone timestamp in unix nanos. |
| mod_revision | [int64](#int64) |  | mod_revision is the revision of the tombstone; zero if the server did not record one. |






<a name="banyandb-pipeline-v1-TracePipelineRegistryServiceExistRequest"></a>

### TracePipelineRegistryServiceExistRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  |  |






<a name="banyandb-pipeline-v1-TracePipelineRegistryServiceExistResponse"></a>

### TracePipelineRegistryServiceExistResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| has_group | [bool](#bool) |  |  |
| has_trace_pipeline_config | [bool](#bool) |  |  |






<a name="banyandb-pipeline-v1-TracePipelineRegistryServiceGetRequest"></a>

### TracePipelineRegistryServiceGetRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  |  |






<a name="banyandb-pipeline-v1-TracePipelineRegistryServiceGetResponse"></a>

### TracePipelineRegistryServiceGetResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| trace_pipeline_config | [banyandb.common.v1.TracePipelineConfig](#banyandb-common-v1-TracePipelineConfig) |  |  |






<a name="banyandb-pipeline-v1-TracePipelineRegistryServiceListRequest"></a>

### TracePipelineRegistryServiceListRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [string](#string) |  |  |






<a name="banyandb-pipeline-v1-TracePipelineRegistryServiceListResponse"></a>

### TracePipelineRegistryServiceListResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| trace_pipeline_config | [banyandb.common.v1.TracePipelineConfig](#banyandb-common-v1-TracePipelineConfig) | repeated |  |






<a name="banyandb-pipeline-v1-TracePipelineRegistryServiceUpdateRequest"></a>

### TracePipelineRegistryServiceUpdateRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| trace_pipeline_config | [banyandb.common.v1.TracePipelineConfig](#banyandb-common-v1-TracePipelineConfig) |  |  |






<a name="banyandb-pipeline-v1-TracePipelineRegistryServiceUpdateResponse"></a>

### TracePipelineRegistryServiceUpdateResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| mod_revision | [int64](#int64) |  |  |





 

 

 


<a name="banyandb-pipeline-v1-TracePipelineRegistryService"></a>

### TracePipelineRegistryService
TracePipelineRegistryService manages TracePipelineConfig resources, mirroring
the registry services of every other schema resource. Create/Update run the
admission and conflict checks of §2.3/§2.4 of the design.

| Method Name | Request Type | Response Type | Description |
| ----------- | ------------ | ------------- | ------------|
| Create | [TracePipelineRegistryServiceCreateRequest](#banyandb-pipeline-v1-TracePipelineRegistryServiceCreateRequest) | [TracePipelineRegistryServiceCreateResponse](#banyandb-pipeline-v1-TracePipelineRegistryServiceCreateResponse) |  |
| Update | [TracePipelineRegistryServiceUpdateRequest](#banyandb-pipeline-v1-TracePipelineRegistryServiceUpdateRequest) | [TracePipelineRegistryServiceUpdateResponse](#banyandb-pipeline-v1-TracePipelineRegistryServiceUpdateResponse) |  |
| Delete | [TracePipelineRegistryServiceDeleteRequest](#banyandb-pipeline-v1-TracePipelineRegistryServiceDeleteRequest) | [TracePipelineRegistryServiceDeleteResponse](#banyandb-pipeline-v1-TracePipelineRegistryServiceDeleteResponse) |  |
| Get | [TracePipelineRegistryServiceGetRequest](#banyandb-pipeline-v1-TracePipelineRegistryServiceGetRequest) | [TracePipelineRegistryServiceGetResponse](#banyandb-pipeline-v1-TracePipelineRegistryServiceGetResponse) |  |
| List | [TracePipelineRegistryServiceListRequest](#banyandb-pipeline-v1-TracePipelineRegistryServiceListRequest) | [TracePipelineRegistryServiceListResponse](#banyandb-pipeline-v1-TracePipelineRegistryServiceListResponse) |  |
| Exist | [TracePipelineRegistryServiceExistRequest](#banyandb-pipeline-v1-TracePipelineRegistryServiceExistRequest) | [TracePipelineRegistryServiceExistResponse](#banyandb-pipeline-v1-TracePipelineRegistryServiceExistResponse) | Exist doesn&#39;t expose an HTTP endpoint. Please use HEAD method to touch Get instead. |

 



<a name="banyandb_property_v1_gossip-proto"></a>
<p align="right"><a href="#top">Top</a></p>

## banyandb/property/v1/gossip.proto



<a name="banyandb-property-v1-PropagationContext"></a>

### PropagationContext



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| nodes | [string](#string) | repeated |  |
| max_propagation_count | [int32](#int32) |  |  |
| current_propagation_count | [int32](#int32) |  |  |
| origin_node | [string](#string) |  |  |






<a name="banyandb-property-v1-PropagationRequest"></a>

### PropagationRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| context | [PropagationContext](#banyandb-property-v1-PropagationContext) |  |  |
| trace_context | [PropagationTraceContext](#banyandb-property-v1-PropagationTraceContext) |  |  |
| group | [string](#string) |  |  |
| shard_id | [uint32](#uint32) |  |  |






<a name="banyandb-property-v1-PropagationResponse"></a>

### PropagationResponse







<a name="banyandb-property-v1-PropagationTraceContext"></a>

### PropagationTraceContext



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| trace_id | [string](#string) |  |  |
| parent_span_id | [string](#string) |  |  |





 

 

 


<a name="banyandb-property-v1-GossipService"></a>

### GossipService


| Method Name | Request Type | Response Type | Description |
| ----------- | ------------ | ------------- | ------------|
| Propagation | [PropagationRequest](#banyandb-property-v1-PropagationRequest) | [PropagationResponse](#banyandb-property-v1-PropagationResponse) | Propagation is used to propagate messages across nodes in the cluster. |

 



<a name="banyandb_property_v1_repair-proto"></a>
<p align="right"><a href="#top">Top</a></p>

## banyandb/property/v1/repair.proto



<a name="banyandb-property-v1-DifferTreeSummary"></a>

### DifferTreeSummary



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| nodes | [TreeLeafNode](#banyandb-property-v1-TreeLeafNode) | repeated | if the nodes is empty, mean the server side don&#39;t have more tree leaf nodes to send. |






<a name="banyandb-property-v1-PropertyMissing"></a>

### PropertyMissing



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| entity | [string](#string) |  |  |






<a name="banyandb-property-v1-PropertySync"></a>

### PropertySync



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| id | [bytes](#bytes) |  |  |
| property | [Property](#banyandb-property-v1-Property) |  |  |
| delete_time | [int64](#int64) |  |  |






<a name="banyandb-property-v1-PropertySyncWithFrom"></a>

### PropertySyncWithFrom



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| from | [PropertySyncFromType](#banyandb-property-v1-PropertySyncFromType) |  |  |
| property | [PropertySync](#banyandb-property-v1-PropertySync) |  |  |






<a name="banyandb-property-v1-RepairRequest"></a>

### RepairRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| tree_root | [TreeRoot](#banyandb-property-v1-TreeRoot) |  | compare stage |
| tree_slots | [TreeSlots](#banyandb-property-v1-TreeSlots) |  |  |
| property_missing | [PropertyMissing](#banyandb-property-v1-PropertyMissing) |  | repair stage case 1: client missing but server existing |
| property_sync | [PropertySync](#banyandb-property-v1-PropertySync) |  | case 2: client existing but server missing case 3: SHA value mismatches |
| wait_next_differ | [WaitNextDifferData](#banyandb-property-v1-WaitNextDifferData) |  | wait next differ tree summary for process |






<a name="banyandb-property-v1-RepairResponse"></a>

### RepairResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| root_compare | [RootCompare](#banyandb-property-v1-RootCompare) |  | compare stage |
| differ_tree_summary | [DifferTreeSummary](#banyandb-property-v1-DifferTreeSummary) |  |  |
| property_sync | [PropertySyncWithFrom](#banyandb-property-v1-PropertySyncWithFrom) |  | repair stage case 1: return from PropertyMissing case 3: return if the client is older |






<a name="banyandb-property-v1-RootCompare"></a>

### RootCompare



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| tree_found | [bool](#bool) |  |  |
| root_sha_match | [bool](#bool) |  |  |






<a name="banyandb-property-v1-TreeLeafNode"></a>

### TreeLeafNode



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| slot_index | [int32](#int32) |  | slot_index is the index of the slot in the tree. |
| exists | [bool](#bool) |  | if the slot is empty, means the server side don&#39;t have the slot. |
| entity | [string](#string) |  | if the slot and entity exists, the SHA value of the entity. |
| sha | [string](#string) |  |  |






<a name="banyandb-property-v1-TreeRoot"></a>

### TreeRoot



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [string](#string) |  |  |
| shard_id | [uint32](#uint32) |  |  |
| root_sha | [string](#string) |  |  |






<a name="banyandb-property-v1-TreeSlotSHA"></a>

### TreeSlotSHA



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| slot | [int32](#int32) |  |  |
| value | [string](#string) |  |  |






<a name="banyandb-property-v1-TreeSlots"></a>

### TreeSlots



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| slot_sha | [TreeSlotSHA](#banyandb-property-v1-TreeSlotSHA) | repeated |  |






<a name="banyandb-property-v1-WaitNextDifferData"></a>

### WaitNextDifferData






 


<a name="banyandb-property-v1-PropertySyncFromType"></a>

### PropertySyncFromType


| Name | Number | Description |
| ---- | ------ | ----------- |
| PROPERTY_SYNC_FROM_TYPE_UNSPECIFIED | 0 |  |
| PROPERTY_SYNC_FROM_TYPE_MISSING | 1 | client missing but server existing |
| PROPERTY_SYNC_FROM_TYPE_SYNC | 2 | client existing but server missing or SHA value mismatches |


 

 


<a name="banyandb-property-v1-RepairService"></a>

### RepairService


| Method Name | Request Type | Response Type | Description |
| ----------- | ------------ | ------------- | ------------|
| Repair | [RepairRequest](#banyandb-property-v1-RepairRequest) stream | [RepairResponse](#banyandb-property-v1-RepairResponse) stream |  |

 



<a name="banyandb_schema_v1_internal-proto"></a>
<p align="right"><a href="#top">Top</a></p>

## banyandb/schema/v1/internal.proto



<a name="banyandb-schema-v1-DeleteSchemaRequest"></a>

### DeleteSchemaRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| delete | [banyandb.property.v1.DeleteRequest](#banyandb-property-v1-DeleteRequest) |  |  |
| update_at | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  | Update the update time for notification |






<a name="banyandb-schema-v1-DeleteSchemaResponse"></a>

### DeleteSchemaResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| found | [bool](#bool) |  |  |






<a name="banyandb-schema-v1-InsertSchemaRequest"></a>

### InsertSchemaRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| property | [banyandb.property.v1.Property](#banyandb-property-v1-Property) |  |  |






<a name="banyandb-schema-v1-InsertSchemaResponse"></a>

### InsertSchemaResponse







<a name="banyandb-schema-v1-ListSchemasRequest"></a>

### ListSchemasRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| query | [banyandb.property.v1.QueryRequest](#banyandb-property-v1-QueryRequest) |  |  |






<a name="banyandb-schema-v1-ListSchemasResponse"></a>

### ListSchemasResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| properties | [banyandb.property.v1.Property](#banyandb-property-v1-Property) | repeated |  |
| delete_times | [int64](#int64) | repeated | delete_times maps to properties in the same order. 0 means not deleted, &gt;0 means deletion timestamp. |






<a name="banyandb-schema-v1-RepairSchemaRequest"></a>

### RepairSchemaRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| property | [banyandb.property.v1.Property](#banyandb-property-v1-Property) |  |  |
| delete_time | [int64](#int64) |  |  |






<a name="banyandb-schema-v1-RepairSchemaResponse"></a>

### RepairSchemaResponse







<a name="banyandb-schema-v1-UpdateSchemaRequest"></a>

### UpdateSchemaRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| property | [banyandb.property.v1.Property](#banyandb-property-v1-Property) |  |  |






<a name="banyandb-schema-v1-UpdateSchemaResponse"></a>

### UpdateSchemaResponse







<a name="banyandb-schema-v1-WatchSchemasRequest"></a>

### WatchSchemasRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| criteria | [banyandb.model.v1.Criteria](#banyandb-model-v1-Criteria) |  |  |
| tag_projection | [string](#string) | repeated |  |






<a name="banyandb-schema-v1-WatchSchemasResponse"></a>

### WatchSchemasResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| event_type | [SchemaEventType](#banyandb-schema-v1-SchemaEventType) |  |  |
| property | [banyandb.property.v1.Property](#banyandb-property-v1-Property) |  |  |
| metadata_only | [bool](#bool) |  |  |
| delete_time | [int64](#int64) |  |  |





 


<a name="banyandb-schema-v1-SchemaEventType"></a>

### SchemaEventType


| Name | Number | Description |
| ---- | ------ | ----------- |
| SCHEMA_EVENT_TYPE_UNSPECIFIED | 0 |  |
| SCHEMA_EVENT_TYPE_INSERT | 1 |  |
| SCHEMA_EVENT_TYPE_UPDATE | 2 |  |
| SCHEMA_EVENT_TYPE_DELETE | 3 |  |
| SCHEMA_EVENT_TYPE_REPLAY_DONE | 4 |  |


 

 


<a name="banyandb-schema-v1-SchemaManagementService"></a>

### SchemaManagementService


| Method Name | Request Type | Response Type | Description |
| ----------- | ------------ | ------------- | ------------|
| InsertSchema | [InsertSchemaRequest](#banyandb-schema-v1-InsertSchemaRequest) | [InsertSchemaResponse](#banyandb-schema-v1-InsertSchemaResponse) |  |
| UpdateSchema | [UpdateSchemaRequest](#banyandb-schema-v1-UpdateSchemaRequest) | [UpdateSchemaResponse](#banyandb-schema-v1-UpdateSchemaResponse) |  |
| ListSchemas | [ListSchemasRequest](#banyandb-schema-v1-ListSchemasRequest) | [ListSchemasResponse](#banyandb-schema-v1-ListSchemasResponse) stream |  |
| DeleteSchema | [DeleteSchemaRequest](#banyandb-schema-v1-DeleteSchemaRequest) | [DeleteSchemaResponse](#banyandb-schema-v1-DeleteSchemaResponse) |  |
| RepairSchema | [RepairSchemaRequest](#banyandb-schema-v1-RepairSchemaRequest) | [RepairSchemaResponse](#banyandb-schema-v1-RepairSchemaResponse) |  |


<a name="banyandb-schema-v1-SchemaUpdateService"></a>

### SchemaUpdateService


| Method Name | Request Type | Response Type | Description |
| ----------- | ------------ | ------------- | ------------|
| WatchSchemas | [WatchSchemasRequest](#banyandb-schema-v1-WatchSchemasRequest) stream | [WatchSchemasResponse](#banyandb-schema-v1-WatchSchemasResponse) stream |  |

 



<a name="banyandb_stream_v1_write-proto"></a>
<p align="right"><a href="#top">Top</a></p>

## banyandb/stream/v1/write.proto



<a name="banyandb-stream-v1-ElementValue"></a>

### ElementValue



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| element_id | [string](#string) |  | element_id could be span_id of a Span or segment_id of a Segment in the context of stream |
| timestamp | [google.protobuf.Timestamp](#google-protobuf-Timestamp) |  | timestamp is in the timeunit of milliseconds. It represents 1) either the start time of a Span/Segment, 2) or the timestamp of a log |
| tag_families | [banyandb.model.v1.TagFamilyForWrite](#banyandb-model-v1-TagFamilyForWrite) | repeated | the order of tag_families&#39; items match TagFamilySpec |






<a name="banyandb-stream-v1-InternalWriteRequest"></a>

### InternalWriteRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| shard_id | [uint32](#uint32) |  |  |
| entity_values | [banyandb.model.v1.TagValue](#banyandb-model-v1-TagValue) | repeated |  |
| request | [WriteRequest](#banyandb-stream-v1-WriteRequest) |  |  |
| raw_element_id | [uint64](#uint64) |  | raw_element_id carries the original storage-internal eID (an already-hashed uint64) forwarded by lifecycle row-replay. When non-zero, the receiver uses it directly and skips the HashStr step on element.element_id, so a logical element migrated through both chunk-sync and row-replay paths keeps the same target-side eID and query-layer dedup stays consistent. SDK and topN write paths leave this unset (0). |






<a name="banyandb-stream-v1-TagFamilySpec"></a>

### TagFamilySpec
TagFamilySpec defines the specification of a tag family.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| name | [string](#string) |  | name of the tag family |
| tag_names | [string](#string) | repeated | names of tags in the tag family |






<a name="banyandb-stream-v1-WriteRequest"></a>

### WriteRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  | the metadata is required only for the first request of gRPC stream. |
| element | [ElementValue](#banyandb-stream-v1-ElementValue) |  | the element is required. |
| message_id | [uint64](#uint64) |  | the message_id is required. |
| tag_family_spec | [TagFamilySpec](#banyandb-stream-v1-TagFamilySpec) | repeated | the tag family specification. If this is not set with the indicated metadata, use the schema definition. If this is not set, use the existing spec declaration from previous requests in the current gRPC stream. |






<a name="banyandb-stream-v1-WriteResponse"></a>

### WriteResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| message_id | [uint64](#uint64) |  | the message_id from request. |
| status | [string](#string) |  | status indicates the request processing result |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  | the metadata from request when request fails |
| status_code | [banyandb.model.v1.Status](#banyandb-model-v1-Status) |  | status_code is the typed form of status. New clients should read it. |
| retry_after_ms | [uint32](#uint32) |  | retry_after_ms, when non-zero, asks the client to pause sending for that long. It rides on an acknowledgement and does not change that acknowledgement&#39;s status. |





 

 

 

 



<a name="banyandb_stream_v1_rpc-proto"></a>
<p align="right"><a href="#top">Top</a></p>

## banyandb/stream/v1/rpc.proto



<a name="banyandb-stream-v1-DeleteExpiredSegmentsRequest"></a>

### DeleteExpiredSegmentsRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [string](#string) |  |  |
| segment_suffixes | [string](#string) | repeated |  |






<a name="banyandb-stream-v1-DeleteExpiredSegmentsResponse"></a>

### DeleteExpiredSegmentsResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| deleted | [int64](#int64) |  |  |





 

 

 


<a name="banyandb-stream-v1-StreamService"></a>

### StreamService


| Method Name | Request Type | Response Type | Description |
| ----------- | ------------ | ------------- | ------------|
| Query | [QueryRequest](#banyandb-stream-v1-QueryRequest) | [QueryResponse](#banyandb-stream-v1-QueryResponse) |  |
| StreamQuery | [StreamQueryRequest](#banyandb-stream-v1-StreamQueryRequest) | [StreamQueryResponse](#banyandb-stream-v1-StreamQueryResponse) stream | StreamQuery runs the same query as Query and returns the elements as they are merged. |
| Write | [WriteRequest](#banyandb-stream-v1-WriteRequest) stream | [WriteResponse](#banyandb-stream-v1-WriteResponse) stream |  |
| DeleteExpiredSegments | [DeleteExpiredSegmentsRequest](#banyandb-stream-v1-DeleteExpiredSegmentsRequest) | [DeleteExpiredSegmentsResponse](#banyandb-stream-v1-DeleteExpiredSegmentsResponse) |  |

 



<a name="banyandb_trace_v1_write-proto"></a>
<p align="right"><a href="#top">Top</a></p>

## banyandb/trace/v1/write.proto



<a name="banyandb-trace-v1-InternalWriteRequest"></a>

### InternalWriteRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| shard_id | [uint32](#uint32) |  |  |
| request | [WriteRequest](#banyandb-trace-v1-WriteRequest) |  |  |






<a name="banyandb-trace-v1-TagSpec"></a>

### TagSpec



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| tag_names | [string](#string) | repeated |  |






<a name="banyandb-trace-v1-WriteRequest"></a>

### WriteRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  |  |
| tags | [banyandb.model.v1.TagValue](#banyandb-model-v1-TagValue) | repeated |  |
| span | [bytes](#bytes) |  |  |
| version | [uint64](#uint64) |  |  |
| tag_spec | [TagSpec](#banyandb-trace-v1-TagSpec) |  |  |






<a name="banyandb-trace-v1-WriteResponse"></a>

### WriteResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| metadata | [banyandb.common.v1.Metadata](#banyandb-common-v1-Metadata) |  |  |
| version | [uint64](#uint64) |  |  |
| status | [string](#string) |  |  |
| status_code | [banyandb.model.v1.Status](#banyandb-model-v1-Status) |  | status_code is the typed form of status. New clients should read it. |
| retry_after_ms | [uint32](#uint32) |  | retry_after_ms, when non-zero, asks the client to pause sending for that long. It rides on an acknowledgement and does not change that acknowledgement&#39;s status. |





 

 

 

 



<a name="banyandb_trace_v1_rpc-proto"></a>
<p align="right"><a href="#top">Top</a></p>

## banyandb/trace/v1/rpc.proto



<a name="banyandb-trace-v1-DeleteExpiredSegmentsRequest"></a>

### DeleteExpiredSegmentsRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [string](#string) |  |  |
| segment_suffixes | [string](#string) | repeated |  |






<a name="banyandb-trace-v1-DeleteExpiredSegmentsResponse"></a>

### DeleteExpiredSegmentsResponse



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| deleted | [int64](#int64) |  |  |





 

 

 


<a name="banyandb-trace-v1-TraceService"></a>

### TraceService


| Method Name | Request Type | Response Type | Description |
| ----------- | ------------ | ------------- | ------------|
| Query | [QueryRequest](#banyandb-trace-v1-QueryRequest) | [QueryResponse](#banyandb-trace-v1-QueryResponse) |  |
| StreamQuery | [StreamQueryRequest](#banyandb-trace-v1-StreamQueryRequest) | [StreamQueryResponse](#banyandb-trace-v1-StreamQueryResponse) stream | StreamQuery runs the same query as Query and returns the traces as they are merged. |
| Write | [WriteRequest](#banyandb-trace-v1-WriteRequest) stream | [WriteResponse](#banyandb-trace-v1-WriteResponse) stream |  |
| DeleteExpiredSegments | [DeleteExpiredSegmentsRequest](#banyandb-trace-v1-DeleteExpiredSegmentsRequest) | [DeleteExpiredSegmentsResponse](#banyandb-trace-v1-DeleteExpiredSegmentsResponse) |  |

 



<a name="banyandb_transfer_v1_common-proto"></a>
<p align="right"><a href="#top">Top</a></p>

## banyandb/transfer/v1/common.proto



<a name="banyandb-transfer-v1-RateLimit"></a>

### RateLimit
RateLimit caps the data a data node handles for a transfer, per node; 0 means unlimited.
In an Export stream the producing node enforces it on that stream: only the producer knows
how many rows it has written. In an ImportRows stream the liaison forwards it to every target
data node, which admits the rows of all imports through one bucket: the rate holds on the
node however many liaisons write to it, and the import that wrote last sets it.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| bytes_per_second | [uint64](#uint64) |  | Bytes per second: the chunks an export sends, after compression, or the internal write requests an import sends to the node. |
| rows_per_second | [uint64](#uint64) |  | Rows per second: the rows an export encodes (CSV only, native ignores it), or the rows an import writes to the node. |





 

 

 

 



<a name="banyandb_transfer_v1_export-proto"></a>
<p align="right"><a href="#top">Top</a></p>

## banyandb/transfer/v1/export.proto



<a name="banyandb-transfer-v1-Ack"></a>

### Ack
Ack is an outcome that carries no data.






<a name="banyandb-transfer-v1-CreateSession"></a>

### CreateSession
CreateSession is the first Plan of an export that will transfer data. Every data node
snapshots the selected groups into a new session and inventories that
snapshot. One session id covers the whole cluster: the client leaves id empty, the liaison
generates it, announces it in the first frame and forwards it, so on a data node id is
always set.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| id | [string](#string) |  |  |
| preempt | [bool](#bool) |  | Remove every session the node holds, whatever its lease says, before creating this one; the removed ids come back in preempted_session_ids. Without it any other session on the node answers ALREADY_EXISTS naming the occupants. |






<a name="banyandb-transfer-v1-DataChunk"></a>

### DataChunk
DataChunk carries the next bytes of the open file.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| content | [bytes](#bytes) |  |  |
| rows | [uint64](#uint64) |  | CSV only: rows the node has written into the open file so far, including rows still buffered by the compressor; file_finished.row_counts holds the final count. Native sends 0. |






<a name="banyandb-transfer-v1-EntityTuple"></a>

### EntityTuple
EntityTuple is one full entity: a value for every entity tag of the stream, in entity order.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| values | [banyandb.model.v1.TagValue](#banyandb-model-v1-TagValue) | repeated |  |






<a name="banyandb-transfer-v1-ExportRequest"></a>

### ExportRequest
ExportRequest is one client frame of an Export stream.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| init | [ExportRequest.Init](#banyandb-transfer-v1-ExportRequest-Init) |  |  |
| segment | [SegmentUnit](#banyandb-transfer-v1-SegmentUnit) |  | A stream, measure or trace unit: the SegmentInventory.unit of a segment, with the shard_ids of all its pieces when the inventory split it. |
| property | [PropertyUnit](#banyandb-transfer-v1-PropertyUnit) |  | A property unit, built from PropertyInventory. |






<a name="banyandb-transfer-v1-ExportRequest-Init"></a>

### ExportRequest.Init
Init is the first frame of a stream.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| session_id | [string](#string) |  | Session created by Plan; every unit is read from its snapshot. |
| target_node | [string](#string) |  | Data node the liaison forwards the stream to: a node_id from the Plan frames. |
| format | [Format](#banyandb-transfer-v1-Format) |  |  |
| compress | [Compress](#banyandb-transfer-v1-Compress) |  |  |
| max_file_size | [uint64](#uint64) |  | Upper bound of one produced file in on-disk bytes; 0 means no split. CSV: a soft bound, a file rolls after the row that reaches it. NATIVE: a hard cap on every .bnc volume, footer and trailer included; a non-zero value below 64 KiB is refused with INVALID_ARGUMENT. |
| rate_limit | [RateLimit](#banyandb-transfer-v1-RateLimit) |  |  |
| csv_annotations | [bool](#bool) |  | CSV only: write a #datatype line before the header of every file. |
| liaison_bytes_per_second | [uint64](#uint64) |  | Byte rate of the relaying liaison, shared by every Export stream that liaison relays: the liaison applies the value of the stream opened last, 0 meaning unlimited, and waits on it before it forwards each chunk. Data nodes ignore it. |
| selection | [Selection](#banyandb-transfer-v1-Selection) |  | Export only the matching rows. Unset exports every row. |
| max_rows | [uint64](#uint64) | optional | Hard limits of this stream over all its units; absent is unlimited. CSV stream units only. Only whole rows are written: the node ends the unit before the first matching row that does not fit, and writes no row of the later units either. |
| max_total_bytes | [uint64](#uint64) | optional | CSV bytes, the header of every file included. Refused with COMPRESS_GZIP, where the size of a file is not known before it is finished. |






<a name="banyandb-transfer-v1-ExportResponse"></a>

### ExportResponse
ExportResponse is one server frame of an Export stream. Order:
ready, then per unit: unit_started, (file_started, chunk*, file_finished)*, unit_finished.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| ready | [Ready](#banyandb-transfer-v1-Ready) |  |  |
| unit_started | [UnitStarted](#banyandb-transfer-v1-UnitStarted) |  |  |
| file_started | [FileStarted](#banyandb-transfer-v1-FileStarted) |  |  |
| chunk | [DataChunk](#banyandb-transfer-v1-DataChunk) |  |  |
| file_finished | [FileFinished](#banyandb-transfer-v1-FileFinished) |  |  |
| unit_finished | [UnitFinished](#banyandb-transfer-v1-UnitFinished) |  |  |






<a name="banyandb-transfer-v1-FileFinished"></a>

### FileFinished
FileFinished closes the open file.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| bytes | [uint64](#uint64) |  | Size and crc32 (IEEE) of the file as written to disk. |
| crc32 | [uint32](#uint32) |  |  |
| entry_count | [uint32](#uint32) |  | Native only: entries in the container footer, required (above 0) for a container volume and 0 for a plain file. CSV sends 0. |
| row_counts | [FileFinished.RowCountsEntry](#banyandb-transfer-v1-FileFinished-RowCountsEntry) | repeated | CSV only: rows per resource name in this file. Native sends none; its counts come from the Plan statistics. |
| schema_mod_revisions | [FileFinished.SchemaModRevisionsEntry](#banyandb-transfer-v1-FileFinished-SchemaModRevisionsEntry) | repeated | CSV only: schema mod revision of every resource the node built the group&#39;s column layout from, whether or not it wrote rows. The client checks that the set and the revisions match the schema it saved, because columns are bound by position. |






<a name="banyandb-transfer-v1-FileFinished-RowCountsEntry"></a>

### FileFinished.RowCountsEntry



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| key | [string](#string) |  |  |
| value | [uint64](#uint64) |  |  |






<a name="banyandb-transfer-v1-FileFinished-SchemaModRevisionsEntry"></a>

### FileFinished.SchemaModRevisionsEntry



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| key | [string](#string) |  |  |
| value | [int64](#int64) |  |  |






<a name="banyandb-transfer-v1-FileStarted"></a>

### FileStarted
FileStarted opens one produced file.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| relative_path | [string](#string) |  | Path relative to the node subtree, e.g. &#34;stream/sw_record/seg-20260907/shard-0-00001.csv.gz&#34;. |
| shard_id | [uint32](#uint32) |  | Shard the file belongs to; meaningless when segment_level is set. |
| segment_level | [bool](#bool) |  | The file belongs to the segment rather than to one shard: CSV index-mode measure rows; native the segment metadata file and the sidx-NNNNN.bnc volumes. |
| shard_index | [uint32](#uint32) |  | Index of shard_id in the unit&#39;s shard list; segment-level files use total_shards. |
| seq | [uint32](#uint32) |  | Sequence of the file within its series, starting at 1: CSV the split number within the shard; native the volume number within its container. |






<a name="banyandb-transfer-v1-PartStat"></a>

### PartStat
PartStat is the per-part view of the ShardStat aggregates. Timestamps are Unix nanoseconds.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| id | [uint64](#uint64) |  |  |
| min_timestamp | [int64](#int64) |  |  |
| max_timestamp | [int64](#int64) |  |  |
| total_count | [uint64](#uint64) |  |  |






<a name="banyandb-transfer-v1-PlanRequest"></a>

### PlanRequest
PlanRequest selects what to enumerate and which view to read. Without a session it reads
the live directories and creates nothing on any node.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| selectors | [Selector](#banyandb-transfer-v1-Selector) | repeated |  |
| create | [CreateSession](#banyandb-transfer-v1-CreateSession) |  |  |
| read | [ReadSession](#banyandb-transfer-v1-ReadSession) |  |  |






<a name="banyandb-transfer-v1-PlanResponse"></a>

### PlanResponse
PlanResponse is one frame of the Plan stream. The liaison stream is: with CreateSession a
`created` frame first; then `units` frames, each carrying units of exactly one
(node, group); then exactly one `summary` frame. A data node bounds the size of each
`units` frame, so a large group spans several consecutive frames, a large segment may
be split into pieces with disjoint shards and a large shard into pieces with disjoint parts;
clients aggregate by (node, catalog, group) and by (segment, shard). A catalog that fails to snapshot fails the
whole call and the liaison rolls the session back.

A data node&#39;s own stream (the liaison&#39;s upstream) follows the same order without the
`created` frame: it never sets node_id or answered_nodes, and its closing `summary`, which
carries only preempted_session_ids, is sent only with CreateSession when anything was
removed.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| created | [SessionCreated](#banyandb-transfer-v1-SessionCreated) |  |  |
| units | [UnitFrame](#banyandb-transfer-v1-UnitFrame) |  |  |
| summary | [PlanSummary](#banyandb-transfer-v1-PlanSummary) |  |  |






<a name="banyandb-transfer-v1-PlanSummary"></a>

### PlanSummary
PlanSummary closes the stream.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| preempted_session_ids | [string](#string) | repeated | Sessions removed while creating because preempt was set (deduplicated, sorted). |
| unreachable_nodes | [string](#string) | repeated | Data nodes the liaison could not plan (live directories and ReadSession only; CreateSession treats any of these as a failure instead): a transport failure, no next frame within the liaison&#39;s maximum wait for a node&#39;s Plan, NotFound (the node no longer holds the requested session), FAILED_PRECONDITION on a node outside a non-empty ReadSession.required_nodes (its lease expired or is unreadable), or a data node without ExportService (UNIMPLEMENTED, an older version during a rolling upgrade). Unit frames already stamped with such a node_id are partial and must be dropped. |
| answered_nodes | [string](#string) | repeated | Data nodes whose Plan stream completed normally, whether or not they held any unit. Every node the liaison planned is in exactly one of answered_nodes and unreachable_nodes, so unreachable_nodes is the coverage gap a client must report. |






<a name="banyandb-transfer-v1-PropertyInventory"></a>

### PropertyInventory
PropertyInventory is one property group on one node: its shards, each holding a document
store without parts or timestamps.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [string](#string) |  |  |
| shards | [PropertyShardStat](#banyandb-transfer-v1-PropertyShardStat) | repeated |  |






<a name="banyandb-transfer-v1-PropertyShardStat"></a>

### PropertyShardStat
PropertyShardStat describes one shard of a property group.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| shard_id | [uint32](#uint32) |  |  |
| estimated_bytes | [uint64](#uint64) |  | On-disk size of the shard&#39;s document store; property has no compressed form, so this is both the compressed and the uncompressed estimate. |
| doc_count | [uint64](#uint64) |  | Documents in the store, including superseded versions and tombstones. |






<a name="banyandb-transfer-v1-PropertyUnit"></a>

### PropertyUnit
PropertyUnit keys the property shards one node holds for one group. Property groups have
no segments, so the unit is the group itself.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [string](#string) |  |  |
| shard_ids | [uint32](#uint32) | repeated |  |






<a name="banyandb-transfer-v1-ReadSession"></a>

### ReadSession
ReadSession is every later Plan of the same export: resuming after an interruption, or
planning again before transferring. It inventories the session&#39;s snapshot and renews its lease,
so the result is the same frozen view CreateSession returned.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| id | [string](#string) |  |  |
| required_nodes | [string](#string) | repeated | The data nodes that must still hold a readable lease of the session: the nodes the client has units left to export from. Empty: every node. A node outside the list whose lease expired or is unreadable (FAILED_PRECONDITION) is reported in unreachable_nodes like one that no longer holds the session, as the client needs nothing more from it; on a listed node, or with the list empty, it fails the whole call. A liaison that predates the field ignores it and fails the call for any node. |






<a name="banyandb-transfer-v1-Ready"></a>

### Ready
Ready answers init once per stream: the node located the session and renewed its lease,
so the client may send units. It also confirms the selection and the limits of init: a node
that predates them ignores them and answers an empty Ready, so a client that asked for them
sends no unit unless it got back exactly what it asked for.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| selection | [Selection](#banyandb-transfer-v1-Selection) |  | Copied from init, as this node applies them; unset when init had none. |
| max_rows | [uint64](#uint64) | optional |  |
| max_total_bytes | [uint64](#uint64) | optional |  |






<a name="banyandb-transfer-v1-SegmentInventory"></a>

### SegmentInventory
SegmentInventory is a SegmentUnit of a stream, measure or trace group with its statistics.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| unit | [SegmentUnit](#banyandb-transfer-v1-SegmentUnit) |  |  |
| segment_version | [string](#string) |  | Version string from the segment metadata file; input of the import version gate. |
| shards | [ShardStat](#banyandb-transfer-v1-ShardStat) | repeated |  |
| segment_level | [SidxStat](#banyandb-transfer-v1-SidxStat) |  | Segment-level series index (the sidx/ directory). Only the first piece of a split segment carries it. |






<a name="banyandb-transfer-v1-SegmentUnit"></a>

### SegmentUnit
SegmentUnit keys one physical unit of a stream, measure or trace group on one node: every
shard the node holds for a segment. A segment whose inventory is too large for one frame
arrives as several SegmentInventory pieces with the same key; a shard too large for one frame
is itself split into ShardStat pieces (see ShardStat), so the same shard id can appear in
several pieces of a segment, never twice in one piece. Stage is not part of the key: it is a
property of the node, reported read-only on the frame that carries the unit.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| catalog | [banyandb.common.v1.Catalog](#banyandb-common-v1-Catalog) |  |  |
| group | [string](#string) |  |  |
| segment_suffix | [string](#string) |  | Segment directory suffix without the &#34;seg-&#34; prefix: 8 digits for day segments, 10 for hour segments. |
| shard_ids | [uint32](#uint32) | repeated | Shards that hold at least one part. Empty means the unit only carries segment-level artifacts (index-mode measure, or a segment whose shards have not flushed yet). No shard is listed twice. |






<a name="banyandb-transfer-v1-Selection"></a>

### Selection
Selection limits a CSV export of stream units to the rows of one stream that lie in a time
range and have one of the given entities. The node refuses it with INVALID_ARGUMENT when the
range is empty, a tuple repeats or does not fit the entity of the stream, the format is not
CSV, or a unit is not a stream unit of the group.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| begin | [int64](#int64) |  | Unix nanoseconds, inclusive. |
| end | [int64](#int64) |  | Unix nanoseconds, exclusive. |
| group | [string](#string) |  | Units of another group are refused. |
| stream | [string](#string) |  | Rows of the other streams of the group do not match. |
| tuples | [EntityTuple](#banyandb-transfer-v1-EntityTuple) | repeated | A row matches when its entity equals one of the tuples. |






<a name="banyandb-transfer-v1-SelectionResult"></a>

### SelectionResult
SelectionResult is what the selection and the limits of init did to one unit. Every matching
row of the unit was written when stopped_by is unspecified and undecidable_rows is 0.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| tuple_rows | [uint64](#uint64) | repeated | Rows written per tuple, in the order of Selection.tuples, zeros included. Empty without a selection. |
| rows | [uint64](#uint64) |  | Rows written. |
| bytes | [uint64](#uint64) |  | CSV bytes written, headers included. |
| stopped_by | [Limit](#banyandb-transfer-v1-Limit) |  | The limit that left a matching row out. A unit that uses up a limit without leaving a row out was not stopped. |
| undecidable_rows | [uint64](#uint64) |  | Rows in the time range that were left out because their stream or entity could not be read or does not fit the schema, so that they might have matched. |






<a name="banyandb-transfer-v1-Selector"></a>

### Selector
Selector names a catalog and optionally its groups. Empty groups means every group of
that catalog; an empty selectors list means every group of every catalog.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| catalog | [banyandb.common.v1.Catalog](#banyandb-common-v1-Catalog) |  |  |
| groups | [string](#string) | repeated |  |






<a name="banyandb-transfer-v1-SessionCreated"></a>

### SessionCreated
SessionCreated announces the id the liaison generated for a CreateSession Plan.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| session_id | [string](#string) |  |  |






<a name="banyandb-transfer-v1-SessionLease"></a>

### SessionLease
SessionLease mirrors the .lease file of an export session plus the catalogs it covers,
which the data node derives from the &lt;export-snapshot-path&gt;/&lt;id&gt; directories it finds.
expires_at drives reclamation by the node&#39;s sweeper; last_heartbeat_at tells a refused
operator when the holder was last seen. Times are Unix nanoseconds of the data node&#39;s
clock; a session whose .lease is not readable reports zero times.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| session_id | [string](#string) |  |  |
| started_at | [int64](#int64) |  |  |
| expires_at | [int64](#int64) |  |  |
| last_heartbeat_at | [int64](#int64) |  |  |
| catalogs | [banyandb.common.v1.Catalog](#banyandb-common-v1-Catalog) | repeated |  |






<a name="banyandb-transfer-v1-SessionsRequest"></a>

### SessionsRequest
SessionsRequest runs one session lifecycle action on every data node; the liaison
streams back one SessionsResponse per node.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| action | [SessionsRequest.Action](#banyandb-transfer-v1-SessionsRequest-Action) |  |  |
| session_id | [string](#string) |  | Required by ACTION_HEARTBEAT and ACTION_RELEASE, ignored by ACTION_LIST. |
| required_nodes | [string](#string) | repeated | ACTION_HEARTBEAT only, ignored by the other actions: the data nodes that must still hold a readable lease of the session, the nodes the client has units left to export from. Empty: every node. A node outside the list whose lease expired or is unreadable (FAILED_PRECONDITION) answers an `error` frame instead of failing the call, as the client needs nothing more from it; on a listed node, or with the list empty, it fails the whole call. A liaison that predates the field ignores it and fails the call for any node. |






<a name="banyandb-transfer-v1-SessionsResponse"></a>

### SessionsResponse
SessionsResponse is one data node&#39;s answer.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| node_id | [string](#string) |  |  |
| session | [SessionLease](#banyandb-transfer-v1-SessionLease) |  | ACTION_LIST: the session this node holds. One session id covers the whole cluster, so a node reports at most one: the newest when leftovers of older sessions exist. |
| none | [Ack](#banyandb-transfer-v1-Ack) |  | ACTION_LIST: the node holds no session. ACTION_RELEASE: the node did not hold session_id, so there was nothing to delete; this is still a success. |
| done | [Ack](#banyandb-transfer-v1-Ack) |  | ACTION_HEARTBEAT: the node renewed the lease. ACTION_RELEASE: the node held the session and deleted it. |
| error | [string](#string) |  | ACTION_HEARTBEAT and ACTION_RELEASE: the node did not complete the action; the frame is still sent so the client can tell which nodes failed. ACTION_HEARTBEAT: the node was unreachable, does not hold the session, or is a data node without ExportService, or (only for a node outside a non-empty required_nodes) its lease expired or is unreadable. An expired or unreadable lease on any other node, or any other node error, fails the whole call instead (FAILED_PRECONDITION for the lease). ACTION_RELEASE: the node was unreachable, removing the session failed, or it is a data node without ExportService. A node that does not hold the session answers `none`. |






<a name="banyandb-transfer-v1-ShardStat"></a>

### ShardStat
ShardStat aggregates the parts of one shard. Timestamps are Unix nanoseconds.

A shard whose part list is too large for one frame arrives as several ShardStat pieces with
the same shard_id and disjoint parts. Only the first piece carries the aggregates (fields 2-7);
the others set only shard_id and parts, so clients concatenate the parts and add up the
aggregates without counting the shard twice.

For trace, estimated_uncompressed_bytes counts the span payload only (tags are excluded),
so it can be below estimated_compressed_bytes; estimated_compressed_bytes is the bytes the
part writer recorded and is a lower bound of the on-disk size.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| shard_id | [uint32](#uint32) |  |  |
| min_timestamp | [int64](#int64) |  |  |
| max_timestamp | [int64](#int64) |  |  |
| estimated_compressed_bytes | [uint64](#uint64) |  | Sizes of the shard&#39;s parts plus its per-shard index directories (stream idx/, trace sidx/). |
| estimated_uncompressed_bytes | [uint64](#uint64) |  |  |
| parts_count | [uint32](#uint32) |  |  |
| total_count | [uint64](#uint64) |  |  |
| parts | [PartStat](#banyandb-transfer-v1-PartStat) | repeated |  |






<a name="banyandb-transfer-v1-SidxStat"></a>

### SidxStat
SidxStat describes the segment-level series index.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| estimated_bytes | [uint64](#uint64) |  |  |
| doc_count | [uint64](#uint64) |  | Documents of the series index, computed only when the current schema declares an index-mode measure in the group (0 otherwise). Those documents are the index-mode rows plus the series entries of the group&#39;s regular measures, so the value is an upper bound of the rows. |
| min_timestamp | [int64](#int64) |  | Range of the &#34;_timestamp&#34; values the series index&#39;s segment footers record (unix nanoseconds), read alongside doc_count and 0 when it is not computed or the index records none. The footers count deleted documents and the series entries of regular measures too, so the range may be wider than the index-mode rows. |
| max_timestamp | [int64](#int64) |  |  |






<a name="banyandb-transfer-v1-UnitFinished"></a>

### UnitFinished
UnitFinished closes one unit. The node produces units one at a time in request order; the
client may send the next unit before this frame arrives.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| warnings | [string](#string) | repeated | Non-fatal findings, such as dropped rows or columns that are empty for a resource. |
| selection | [SelectionResult](#banyandb-transfer-v1-SelectionResult) |  | Set when init carried a selection or a limit. |






<a name="banyandb-transfer-v1-UnitFrame"></a>

### UnitFrame
UnitFrame carries units of one group on one node: all of them, or one bounded slice of a
large group.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| node_id | [string](#string) |  | Stamped by the liaison from the upstream connection; a data node leaves it empty. |
| stage | [string](#string) |  | The node&#39;s resolved lifecycle stage for this group. Empty for the default tier: the group declares no stages, the node has no labels, or the labels match no stage. Only groups the schema registry knows are listed, in every mode. |
| units | [UnitInventory](#banyandb-transfer-v1-UnitInventory) | repeated |  |






<a name="banyandb-transfer-v1-UnitInventory"></a>

### UnitInventory
UnitInventory is one unit on one node together with its statistics. Property groups have
no segments, so they are inventoried per group instead of per segment.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| segment | [SegmentInventory](#banyandb-transfer-v1-SegmentInventory) |  |  |
| property | [PropertyInventory](#banyandb-transfer-v1-PropertyInventory) |  |  |






<a name="banyandb-transfer-v1-UnitStarted"></a>

### UnitStarted
UnitStarted opens one unit and carries its progress denominators.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| total_shards | [uint32](#uint32) |  | Number of shards in the unit; 0 for units that only have segment-level data. |
| total_parts | [uint32](#uint32) |  | Live parts of the unit&#39;s shards in the snapshot; 0 for units without parts (property, segment-level data only). |





 


<a name="banyandb-transfer-v1-Compress"></a>

### Compress
Compress is the on-disk compression of exported files. The client always names one.

| Name | Number | Description |
| ---- | ------ | ----------- |
| COMPRESS_UNSPECIFIED | 0 |  |
| COMPRESS_NONE | 1 |  |
| COMPRESS_GZIP | 2 |  |



<a name="banyandb-transfer-v1-Format"></a>

### Format
Format is the artifact format of one export.

| Name | Number | Description |
| ---- | ------ | ----------- |
| FORMAT_UNSPECIFIED | 0 |  |
| FORMAT_NATIVE | 1 | FORMAT_NATIVE packs the engine files byte for byte into .bnc containers; it is never compressed. ImportService.ImportParts imports it. |
| FORMAT_CSV | 2 | FORMAT_CSV writes logical rows, one CSV stream per unit and shard. |



<a name="banyandb-transfer-v1-Limit"></a>

### Limit
Limit names the limit of ExportRequest.Init that stopped a unit.

| Name | Number | Description |
| ---- | ------ | ----------- |
| LIMIT_UNSPECIFIED | 0 | The unit was read to its end. |
| LIMIT_ROWS | 1 | LIMIT_ROWS is Init.max_rows. It is reported too when one row breaks both limits. |
| LIMIT_BYTES | 2 | LIMIT_BYTES is Init.max_total_bytes. |



<a name="banyandb-transfer-v1-SessionsRequest-Action"></a>

### SessionsRequest.Action


| Name | Number | Description |
| ---- | ------ | ----------- |
| ACTION_UNSPECIFIED | 0 |  |
| ACTION_LIST | 1 | Read-only: every node reports the session it holds (the newest) or none. An unreachable node fails the whole call, so &#34;clean&#34; and &#34;silent&#34; cannot look alike. |
| ACTION_HEARTBEAT | 2 | The heartbeat: renew the lease of session_id on every node. |
| ACTION_RELEASE | 3 | Delete the snapshot of session_id on every node; a node that does not hold it still succeeds (answering `none`), so the action is idempotent. |


 

 


<a name="banyandb-transfer-v1-ExportService"></a>

### ExportService
ExportService is served by the liaison gRPC endpoint (17912) in both cluster and
standalone deployments. Plan fans out to every data node and relays frames one by one;
Sessions fans out one lifecycle action and reports per node. Every method must be
registered in GlobalMethodPolicies(), otherwise the liaison refuses to start.

| Method Name | Request Type | Response Type | Description |
| ----------- | ------------ | ------------- | ------------|
| Plan | [PlanRequest](#banyandb-transfer-v1-PlanRequest) | [PlanResponse](#banyandb-transfer-v1-PlanResponse) stream | Plan enumerates the per-segment units (per-group for property) a selector hits. Each segment unit lists the shards the node holds for that segment. Without a session it reads the live directories. CreateSession snapshots first and announces the new session id in the first frame; ReadSession reads that snapshot and renews its lease. |
| Sessions | [SessionsRequest](#banyandb-transfer-v1-SessionsRequest) | [SessionsResponse](#banyandb-transfer-v1-SessionsResponse) stream | Sessions runs one lifecycle action (list, heartbeat, release) on every data node and streams one frame per node, stamped with node_id by the liaison. |
| Export | [ExportRequest](#banyandb-transfer-v1-ExportRequest) stream | [ExportResponse](#banyandb-transfer-v1-ExportResponse) stream | Export streams the files of one data node&#39;s units out of an export session snapshot. The first request frame is init (session, target node, format, selection, limits); every later frame carries exactly one unit. The node produces units one at a time in request order, and the client may send the next unit before unit_finished for the previous one. The liaison forwards the stream to init.target_node; it may split a chunk into smaller ones with the same rows to apply its byte rate. Export neither creates nor removes the snapshot. |

 



<a name="banyandb_transfer_v1_import-proto"></a>
<p align="right"><a href="#top">Top</a></p>

## banyandb/transfer/v1/import.proto



<a name="banyandb-transfer-v1-ImportPartsRequest"></a>

### ImportPartsRequest
ImportPartsRequest is one frame of an ImportParts stream.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| init | [ImportPartsRequest.Init](#banyandb-transfer-v1-ImportPartsRequest-Init) |  |  |
| chunk | [ImportPartsRequest.Chunk](#banyandb-transfer-v1-ImportPartsRequest-Chunk) |  |  |
| completion | [ImportPartsRequest.Completion](#banyandb-transfer-v1-ImportPartsRequest-Completion) |  |  |






<a name="banyandb-transfer-v1-ImportPartsRequest-Chunk"></a>

### ImportPartsRequest.Chunk
Chunk carries the next bytes of the payload. The liaison relays each chunk as one SyncPart
frame to every target.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| data | [bytes](#bytes) |  | data is at most 4 MiB (4194304 bytes); a larger chunk is refused with INVALID_ARGUMENT. A data node&#39;s --max-recv-msg-size must exceed that plus the frame overhead. |
| files | [ImportPartsRequest.FileSlice](#banyandb-transfer-v1-ImportPartsRequest-FileSlice) | repeated |  |






<a name="banyandb-transfer-v1-ImportPartsRequest-Completion"></a>

### ImportPartsRequest.Completion
Completion ends the payload. total_bytes and total_chunks must equal the bytes and chunks
sent; a payload carries at least one chunk.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| total_bytes | [uint64](#uint64) |  |  |
| total_chunks | [uint32](#uint32) |  |  |






<a name="banyandb-transfer-v1-ImportPartsRequest-FileSlice"></a>

### ImportPartsRequest.FileSlice
FileSlice is a piece of one file in a chunk; the slices of a chunk follow each other.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| name | [string](#string) |  | name is the file name as it is on disk, such as &#34;primary.bin&#34; or &#34;000000000012.seg&#34;. |
| size | [uint32](#uint32) |  |  |
| part_index | [uint32](#uint32) |  | part_index indexes Init.parts. |






<a name="banyandb-transfer-v1-ImportPartsRequest-Init"></a>

### ImportPartsRequest.Init
Init opens the stream for one payload.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| catalog | [banyandb.common.v1.Catalog](#banyandb-common-v1-Catalog) |  |  |
| group | [string](#string) |  |  |
| stage | [string](#string) |  | stage is the lifecycle stage of the target group; empty means &#34;hot&#34;. Ignored for KIND_PROPERTY, whose groups have no stages. |
| shard_id | [uint32](#uint32) |  | shard_id is the shard of a KIND_PART, KIND_ELEMENT_INDEX or KIND_PROPERTY payload; it is ignored for KIND_SERIES_INDEX. |
| shard_ids | [uint32](#uint32) | repeated | shard_ids are the shards a KIND_SERIES_INDEX payload covers; its targets are the union of their nodes, and an empty list means every shard of the target stage. Ignored for other kinds. |
| kind | [ImportPartsRequest.Kind](#banyandb-transfer-v1-ImportPartsRequest-Kind) |  |  |
| segment_version | [string](#string) |  | segment_version is the file format version of the source segment; the data nodes refuse a version they cannot read. KIND_PROPERTY carries no segment, so it may leave this empty, and the liaison then sends its own file format version. |
| parts | [ImportPartsRequest.PartInfo](#banyandb-transfer-v1-ImportPartsRequest-PartInfo) | repeated | parts lists the parts of a KIND_PART payload, core part first; an index payload carries one entry with its time range, id 0 and no part type; a KIND_PROPERTY payload carries none. |
| retry_nodes | [string](#string) | repeated | retry_nodes, when set, restricts the payload to these nodes of its targets; a node outside the targets is refused. |






<a name="banyandb-transfer-v1-ImportPartsRequest-PartInfo"></a>

### ImportPartsRequest.PartInfo
PartInfo describes one part of a KIND_PART stream, or the time range of an index stream.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| id | [uint64](#uint64) |  | id is the source part id. Every entry of a KIND_PART payload carries the same id, the core part&#39;s; the entries are told apart by part_type. Index and property payloads leave it 0. |
| part_type | [string](#string) |  | part_type is empty for a core part, which the liaison relays as the cluster wire&#39;s &#34;core&#34;, and the index name for a trace secondary index part. Index payloads leave it empty. |
| compressed_size_bytes | [uint64](#uint64) |  |  |
| uncompressed_size_bytes | [uint64](#uint64) |  |  |
| total_count | [uint64](#uint64) |  |  |
| blocks_count | [uint64](#uint64) |  |  |
| min_timestamp | [int64](#int64) |  |  |
| max_timestamp | [int64](#int64) |  |  |
| min_key | [int64](#int64) |  |  |
| max_key | [int64](#int64) |  |  |






<a name="banyandb-transfer-v1-ImportPartsResponse"></a>

### ImportPartsResponse
ImportPartsResponse reports every target of one payload.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| requested_copies | [uint32](#uint32) |  | requested_copies is the copies the target stage asks for per shard (replicas &#43; 1). For KIND_SERIES_INDEX, whose targets are the union of several shards&#39; nodes, it is not comparable with the number of targets. |
| targets | [ImportPartsResponse.TargetResult](#banyandb-transfer-v1-ImportPartsResponse-TargetResult) | repeated |  |






<a name="banyandb-transfer-v1-ImportPartsResponse-TargetResult"></a>

### ImportPartsResponse.TargetResult
TargetResult is the result of one target data node.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| node | [string](#string) |  |  |
| success | [bool](#bool) |  |  |
| error | [string](#string) |  |  |
| completion_sent | [bool](#bool) |  | completion_sent tells that the completion reached this target and the target failed without answering it, so it may have committed the payload. A client must not push such a payload again when storing it twice duplicates data. It is false with FAILURE_CAUSE_REFUSED: an answer, even a refusal, is a definite outcome. |
| failure_cause | [ImportPartsResponse.FailureCause](#banyandb-transfer-v1-ImportPartsResponse-FailureCause) |  | failure_cause tells why the target failed; it is FAILURE_CAUSE_UNSPECIFIED on a success. A client takes a value it does not know as FAILURE_CAUSE_UNSPECIFIED. |






<a name="banyandb-transfer-v1-ImportRowsRequest"></a>

### ImportRowsRequest



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| init | [ImportRowsRequest.Init](#banyandb-transfer-v1-ImportRowsRequest-Init) |  |  |
| batch | [ImportRowsRequest.RowBatch](#banyandb-transfer-v1-ImportRowsRequest-RowBatch) |  |  |






<a name="banyandb-transfer-v1-ImportRowsRequest-Init"></a>

### ImportRowsRequest.Init
Init opens the stream for one (catalog, group, stage).


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| catalog | [banyandb.common.v1.Catalog](#banyandb-common-v1-Catalog) |  |  |
| group | [string](#string) |  |  |
| stage | [string](#string) |  | stage is the lifecycle stage of the target group; empty means &#34;hot&#34;. A lifecycle stage the group names &#34;hot&#34; (case-insensitive) takes precedence; otherwise &#34;hot&#34; is the default stage: the nodes matching no stage, narrowed by the liaison&#39;s data node selector, with the group&#39;s top-level shard_num and replicas. A stage the target group does not define falls back to &#34;hot&#34;. Ignored for property. |
| liaison_bytes_per_second | [uint64](#uint64) |  | liaison_bytes_per_second caps the bytes this liaison receives for imports, shared by every import stream of the process; the stream opened last sets it. 0 means unlimited. |
| rate_limit | [RateLimit](#banyandb-transfer-v1-RateLimit) |  | rate_limit caps what each target data node admits from every import, however many liaisons write to it: the liaison forwards it to the node in the init frame of every write stream, and the node pays each batch, replicas included, before writing it. The import that wrote last sets the node&#39;s rates. A batch the node cannot admit soon enough is answered busy unwritten, and the liaison resends it. |






<a name="banyandb-transfer-v1-ImportRowsRequest-MeasureRow"></a>

### ImportRowsRequest.MeasureRow
MeasureRow is one measure data point.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| name | [string](#string) |  |  |
| point | [banyandb.measure.v1.DataPointValue](#banyandb-measure-v1-DataPointValue) |  | point carries tag families and fields in the declaration order of the target schema; its version must not be 0. |






<a name="banyandb-transfer-v1-ImportRowsRequest-MeasureRows"></a>

### ImportRowsRequest.MeasureRows



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| rows | [ImportRowsRequest.MeasureRow](#banyandb-transfer-v1-ImportRowsRequest-MeasureRow) | repeated |  |






<a name="banyandb-transfer-v1-ImportRowsRequest-PropertyRow"></a>

### ImportRowsRequest.PropertyRow
PropertyRow is one property revision; its group must equal the init group.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| property | [banyandb.property.v1.Property](#banyandb-property-v1-Property) |  |  |
| delete_time | [int64](#int64) |  | delete_time is 0 for a live revision, otherwise the source deletion time. |






<a name="banyandb-transfer-v1-ImportRowsRequest-PropertyRows"></a>

### ImportRowsRequest.PropertyRows



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| rows | [ImportRowsRequest.PropertyRow](#banyandb-transfer-v1-ImportRowsRequest-PropertyRow) | repeated |  |






<a name="banyandb-transfer-v1-ImportRowsRequest-RowBatch"></a>

### ImportRowsRequest.RowBatch
RowBatch carries rows of exactly one catalog, the one of init.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| batch_seq | [uint64](#uint64) |  | batch_seq is monotonic within the stream, starting at 0. |
| stream | [ImportRowsRequest.StreamRows](#banyandb-transfer-v1-ImportRowsRequest-StreamRows) |  |  |
| measure | [ImportRowsRequest.MeasureRows](#banyandb-transfer-v1-ImportRowsRequest-MeasureRows) |  |  |
| trace | [ImportRowsRequest.TraceRows](#banyandb-transfer-v1-ImportRowsRequest-TraceRows) |  |  |
| property | [ImportRowsRequest.PropertyRows](#banyandb-transfer-v1-ImportRowsRequest-PropertyRows) |  |  |






<a name="banyandb-transfer-v1-ImportRowsRequest-StreamRow"></a>

### ImportRowsRequest.StreamRow
StreamRow is one stream element.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| name | [string](#string) |  |  |
| element | [banyandb.stream.v1.ElementValue](#banyandb-stream-v1-ElementValue) |  | element carries the tag families in the declaration order of the target schema. |
| raw_element_id | [uint64](#uint64) |  | raw_element_id is the stored element id of the source, kept as is by the receiver. |






<a name="banyandb-transfer-v1-ImportRowsRequest-StreamRows"></a>

### ImportRowsRequest.StreamRows



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| rows | [ImportRowsRequest.StreamRow](#banyandb-transfer-v1-ImportRowsRequest-StreamRow) | repeated |  |






<a name="banyandb-transfer-v1-ImportRowsRequest-TraceRow"></a>

### ImportRowsRequest.TraceRow
TraceRow is one span.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| name | [string](#string) |  |  |
| tags | [banyandb.model.v1.TagValue](#banyandb-model-v1-TagValue) | repeated | tags follow the declaration order of the target schema. |
| span | [bytes](#bytes) |  |  |






<a name="banyandb-transfer-v1-ImportRowsRequest-TraceRows"></a>

### ImportRowsRequest.TraceRows



| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| rows | [ImportRowsRequest.TraceRow](#banyandb-transfer-v1-ImportRowsRequest-TraceRow) | repeated |  |






<a name="banyandb-transfer-v1-ImportRowsResponse"></a>

### ImportRowsResponse
ImportRowsResponse acknowledges one batch. Accepted means every target data node wrote the
batch: a node writes again the rows that failed before they were stored, for a bounded time,
and answers with an error the rows it still could not write.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| batch_seq | [uint64](#uint64) |  |  |






<a name="banyandb-transfer-v1-ImportWrite"></a>

### ImportWrite
ImportWrite is one frame a liaison sends to a data node on an import topic. A batch opens
with an init frame and carries one row in every later frame.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| init | [ImportWriteInit](#banyandb-transfer-v1-ImportWriteInit) |  | init is set on the first frame only. |
| measure | [banyandb.measure.v1.InternalWriteRequest](#banyandb-measure-v1-InternalWriteRequest) |  |  |
| stream | [banyandb.stream.v1.InternalWriteRequest](#banyandb-stream-v1-InternalWriteRequest) |  |  |
| trace | [banyandb.trace.v1.InternalWriteRequest](#banyandb-trace-v1-InternalWriteRequest) |  |  |
| property | [banyandb.property.v1.InternalRepairRequest](#banyandb-property-v1-InternalRepairRequest) |  |  |






<a name="banyandb-transfer-v1-ImportWriteInit"></a>

### ImportWriteInit
ImportWriteInit is what an import asks of the data node receiving its rows.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| rate_limit | [RateLimit](#banyandb-transfer-v1-RateLimit) |  | rate_limit is the import&#39;s Init.rate_limit; unset means unlimited. |






<a name="banyandb-transfer-v1-TargetsRequest"></a>

### TargetsRequest
TargetsRequest names one (group, stage) of the target cluster; one per call keeps every
response small.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [string](#string) |  |  |
| stage | [string](#string) |  |  |






<a name="banyandb-transfer-v1-TargetsResponse"></a>

### TargetsResponse
TargetsResponse is the placement of one (group, stage).


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| group | [string](#string) |  |  |
| stage | [string](#string) |  | stage is the stage actually used: &#34;hot&#34; after a fallback. |
| shard_num | [uint32](#uint32) |  |  |
| copies | [uint32](#uint32) |  | copies is replicas &#43; 1, the number of nodes each shard should be written to. |
| shards | [TargetsResponse.Shard](#banyandb-transfer-v1-TargetsResponse-Shard) | repeated |  |
| inactive_node_ids | [string](#string) | repeated | inactive_node_ids lists the route&#39;s nodes this liaison is not connected to right now. |
| group_deleting | [bool](#bool) |  | group_deleting reports that the stored group is being deleted, so writes would be refused. |






<a name="banyandb-transfer-v1-TargetsResponse-Shard"></a>

### TargetsResponse.Shard
Shard lists the nodes one shard is written to.


| Field | Type | Label | Description |
| ----- | ---- | ----- | ----------- |
| shard_id | [uint32](#uint32) |  |  |
| node_ids | [string](#string) | repeated |  |





 


<a name="banyandb-transfer-v1-ImportPartsRequest-Kind"></a>

### ImportPartsRequest.Kind
Kind is what one ImportParts stream carries. The liaison refuses a (catalog, kind) pair not
listed below with INVALID_ARGUMENT.

| Name | Number | Description |
| ---- | ------ | ----------- |
| KIND_UNSPECIFIED | 0 |  |
| KIND_PART | 1 | KIND_PART is one core part, plus the trace secondary index parts sharing its id (stream, measure, trace). |
| KIND_SERIES_INDEX | 2 | KIND_SERIES_INDEX is the series index segments of one segment; it is sent to the union of the nodes of the shards in Init.shard_ids (stream, measure, trace). |
| KIND_ELEMENT_INDEX | 3 | KIND_ELEMENT_INDEX is the element index segments of one stream shard (stream only). |
| KIND_PROPERTY | 4 | KIND_PROPERTY is the native index files of one property shard (property only). |



<a name="banyandb-transfer-v1-ImportPartsResponse-FailureCause"></a>

### ImportPartsResponse.FailureCause
FailureCause tells why a target failed; TargetResult.completion_sent tells when. A client
takes a value it does not know as FAILURE_CAUSE_UNSPECIFIED.

| Name | Number | Description |
| ---- | ------ | ----------- |
| FAILURE_CAUSE_UNSPECIFIED | 0 | FAILURE_CAUSE_UNSPECIFIED is a success, or a failure from a liaison that reports no cause. |
| FAILURE_CAUSE_UNREACHABLE | 1 | FAILURE_CAUSE_UNREACHABLE is a target whose stream could not be opened: nothing was sent. |
| FAILURE_CAUSE_REFUSED | 2 | FAILURE_CAUSE_REFUSED is a target that answered a frame with a SyncStatus other than the expected one: a definite outcome. A stream the target ended with a gRPC error status is FAILURE_CAUSE_STREAM_BROKEN. |
| FAILURE_CAUSE_STREAM_BROKEN | 3 | FAILURE_CAUSE_STREAM_BROKEN is a target whose stream broke: sending or receiving failed. |
| FAILURE_CAUSE_NO_ANSWER | 4 | FAILURE_CAUSE_NO_ANSWER is a target the liaison stopped waiting for: it answered nothing to one frame within the liaison&#39;s wait. With completion_sent it may still be committing the payload, so a count read soon after cannot tell that it did not land. |


 

 


<a name="banyandb-transfer-v1-ImportService"></a>

### ImportService
ImportService is served by the liaison gRPC endpoint (17912) in both cluster and
standalone deployments. It imports an artifact into the data nodes of a target stage:
ImportRows replays the rows of a CSV artifact, ImportParts relays the files of a native one.
Every method must be registered in GlobalMethodPolicies(), otherwise the
liaison refuses to start.

| Method Name | Request Type | Response Type | Description |
| ----------- | ------------ | ------------- | ------------|
| ImportRows | [ImportRowsRequest](#banyandb-transfer-v1-ImportRowsRequest) stream | [ImportRowsResponse](#banyandb-transfer-v1-ImportRowsResponse) stream | ImportRows replays rows of one (catalog, group, stage). The first request frame is init; every later frame is one batch, acknowledged by one response echoing its batch_seq once every target data node accepted it. A failed batch ends the stream with a gRPC status whose message starts with &#34;batch_seq=&lt;n&gt;&#34;. A failure not tied to a received batch (a receive error, an oversized frame, a frame that is not a batch, a canceled stream) carries no batch_seq and is attributed to the oldest unacknowledged batch. |
| Targets | [TargetsRequest](#banyandb-transfer-v1-TargetsRequest) | [TargetsResponse](#banyandb-transfer-v1-TargetsResponse) | Targets reports, read-only, the data nodes each shard of one (group, stage) is written to. |
| ImportParts | [ImportPartsRequest](#banyandb-transfer-v1-ImportPartsRequest) stream | [ImportPartsResponse](#banyandb-transfer-v1-ImportPartsResponse) | ImportParts relays the files of one payload of a native artifact (one part with its trace secondary index parts, one segment&#39;s series index, one shard&#39;s element index, or one property shard) to every target data node of the payload&#39;s (group, stage, shard) over the chunked sync protocol. The first frame is init, then chunks, then one completion; the liaison forwards every chunk to all targets and waits for all of them before it reads the next, and answers once every target finished, reporting each target on its own. A frame over the liaison&#39;s receive size limit ends the stream with RESOURCE_EXHAUSTED and the MESSAGE_TOO_LARGE detail, which a retry cannot fix. |

 



## Scalar Value Types

| .proto Type | Notes | C++ | Java | Python | Go | C# | PHP | Ruby |
| ----------- | ----- | --- | ---- | ------ | -- | -- | --- | ---- |
| <a name="double" /> double |  | double | double | float | float64 | double | float | Float |
| <a name="float" /> float |  | float | float | float | float32 | float | float | Float |
| <a name="int32" /> int32 | Uses variable-length encoding. Inefficient for encoding negative numbers – if your field is likely to have negative values, use sint32 instead. | int32 | int | int | int32 | int | integer | Bignum or Fixnum (as required) |
| <a name="int64" /> int64 | Uses variable-length encoding. Inefficient for encoding negative numbers – if your field is likely to have negative values, use sint64 instead. | int64 | long | int/long | int64 | long | integer/string | Bignum |
| <a name="uint32" /> uint32 | Uses variable-length encoding. | uint32 | int | int/long | uint32 | uint | integer | Bignum or Fixnum (as required) |
| <a name="uint64" /> uint64 | Uses variable-length encoding. | uint64 | long | int/long | uint64 | ulong | integer/string | Bignum or Fixnum (as required) |
| <a name="sint32" /> sint32 | Uses variable-length encoding. Signed int value. These more efficiently encode negative numbers than regular int32s. | int32 | int | int | int32 | int | integer | Bignum or Fixnum (as required) |
| <a name="sint64" /> sint64 | Uses variable-length encoding. Signed int value. These more efficiently encode negative numbers than regular int64s. | int64 | long | int/long | int64 | long | integer/string | Bignum |
| <a name="fixed32" /> fixed32 | Always four bytes. More efficient than uint32 if values are often greater than 2^28. | uint32 | int | int | uint32 | uint | integer | Bignum or Fixnum (as required) |
| <a name="fixed64" /> fixed64 | Always eight bytes. More efficient than uint64 if values are often greater than 2^56. | uint64 | long | int/long | uint64 | ulong | integer/string | Bignum |
| <a name="sfixed32" /> sfixed32 | Always four bytes. | int32 | int | int | int32 | int | integer | Bignum or Fixnum (as required) |
| <a name="sfixed64" /> sfixed64 | Always eight bytes. | int64 | long | int/long | int64 | long | integer/string | Bignum |
| <a name="bool" /> bool |  | bool | boolean | boolean | bool | bool | boolean | TrueClass/FalseClass |
| <a name="string" /> string | A string must always contain UTF-8 encoded or 7-bit ASCII text. | string | String | str/unicode | string | string | string | String (UTF-8) |
| <a name="bytes" /> bytes | May contain any arbitrary sequence of bytes. | string | ByteString | str | []byte | ByteString | string | String (ASCII-8BIT) |

