"""CDK app: history capture, plan storage and the Distributed Map repair executor.

    cd infra && cdk deploy UnwriteDemo     # with the demo shop tables
"""

from __future__ import annotations

from pathlib import Path

import aws_cdk as cdk
from aws_cdk import aws_cloudtrail as cloudtrail
from aws_cdk import aws_dynamodb as ddb
from aws_cdk import aws_events as eventbridge
from aws_cdk import aws_events_targets as targets
from aws_cdk import aws_iam as iam
from aws_cdk import aws_lambda as lambda_
from aws_cdk import aws_lambda_event_sources as events
from aws_cdk import aws_s3 as s3
from aws_cdk import aws_sqs as sqs
from aws_cdk import aws_stepfunctions as sfn
from aws_cdk import aws_stepfunctions_tasks as tasks
from constructs import Construct

SRC = str(Path(__file__).resolve().parent.parent / "src")


class UnwriteStack(cdk.Stack):
    def __init__(self, scope: Construct, cid: str, *, demo_tables: bool = True, **kw) -> None:
        super().__init__(scope, cid, **kw)
        destroy = cdk.RemovalPolicy.DESTROY

        history = ddb.TableV2(
            self, "History",
            partition_key=ddb.Attribute(name="pk", type=ddb.AttributeType.STRING),
            sort_key=ddb.Attribute(name="sk", type=ddb.AttributeType.STRING),
            global_secondary_indexes=[ddb.GlobalSecondaryIndexPropsV2(
                index_name="by_deploy",
                partition_key=ddb.Attribute(name="gpk", type=ddb.AttributeType.STRING),
                sort_key=ddb.Attribute(name="gsk", type=ddb.AttributeType.STRING))],
            removal_policy=destroy,
        )

        watched: list[ddb.TableV2] = []
        if demo_tables:
            for name in ("Products", "Orders", "Search"):
                watched.append(ddb.TableV2(
                    self, name,
                    partition_key=ddb.Attribute(name="pk", type=ddb.AttributeType.STRING),
                    sort_key=ddb.Attribute(name="sk", type=ddb.AttributeType.STRING),
                    dynamo_stream=ddb.StreamViewType.NEW_AND_OLD_IMAGES,
                    point_in_time_recovery_specification=ddb.PointInTimeRecoverySpecification(
                        point_in_time_recovery_enabled=True),  # for the PITR baseline timing
                    removal_policy=destroy,
                ))

        code = lambda_.Code.from_asset(SRC, exclude=["**/__pycache__", "*.pyc"])
        env = {"UNWRITE_HISTORY_TABLE": history.table_name}

        # ---- capture: Streams -> history (idempotent, so retries are safe)
        dlq = sqs.Queue(self, "CaptureDLQ", retention_period=cdk.Duration.days(14))
        capture = lambda_.Function(
            self, "Capture", runtime=lambda_.Runtime.PYTHON_3_13, architecture=lambda_.Architecture.ARM_64,
            handler="unwrite.capture.lambda_handler", code=code, memory_size=512,
            timeout=cdk.Duration.seconds(60), environment=env)
        history.grant_read_write_data(capture)
        for t in watched:
            capture.add_event_source(events.DynamoEventSource(
                t, starting_position=lambda_.StartingPosition.TRIM_HORIZON, batch_size=100,
                bisect_batch_on_error=True, retry_attempts=10, on_failure=events.SqsDlq(dlq)))

        # ---- capture: S3 object events -> EventBridge -> SQS -> history. SQS batches the
        # events and caps concurrency; events are unordered, which capture handles (sequencer).
        assets = None
        if demo_tables:
            assets = s3.Bucket(self, "Assets", versioned=True, event_bridge_enabled=True,
                               removal_policy=destroy, auto_delete_objects=True, enforce_ssl=True,
                               block_public_access=s3.BlockPublicAccess.BLOCK_ALL)
            s3_dlq = sqs.Queue(self, "ObjectEventsDLQ", retention_period=cdk.Duration.days(14))
            s3_queue = sqs.Queue(self, "ObjectEvents", visibility_timeout=cdk.Duration.minutes(2),
                                 dead_letter_queue=sqs.DeadLetterQueue(queue=s3_dlq, max_receive_count=5))
            eventbridge.Rule(self, "ObjectEventsRule", event_pattern=eventbridge.EventPattern(
                source=["aws.s3"], detail_type=["Object Created", "Object Deleted"],
                detail={"bucket": {"name": [assets.bucket_name]}}),
                targets=[targets.SqsQueue(s3_queue)])
            capture_s3 = lambda_.Function(
                self, "CaptureObjects", runtime=lambda_.Runtime.PYTHON_3_13,
                architecture=lambda_.Architecture.ARM_64, handler="unwrite.capture.s3_lambda_handler",
                code=code, memory_size=512, timeout=cdk.Duration.seconds(60), environment=env)
            history.grant_read_write_data(capture_s3)
            assets.grant_read(capture_s3)  # HeadObject and ListObjectVersions on each event
            capture_s3.add_event_source(events.SqsEventSource(
                s3_queue, batch_size=50, max_batching_window=cdk.Duration.seconds(1), max_concurrency=2,
                report_batch_item_failures=False))

        # ---- attribution: CloudTrail data events for writes to the watched tables and bucket
        # -> EventBridge -> SQS -> history. Lets a plan select an unstamped script's writes by
        # the IAM principal that made them (unwrite.trail).
        if demo_tables:
            logs = s3.Bucket(self, "TrailLogs", removal_policy=destroy, auto_delete_objects=True,
                             enforce_ssl=True, block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
                             lifecycle_rules=[s3.LifecycleRule(expiration=cdk.Duration.days(3))])
            write_trail = cloudtrail.Trail(self, "WriteTrail", bucket=logs, is_multi_region_trail=False,
                                           include_global_service_events=False, enable_file_validation=False)
            # Advanced selectors only: data events for these resources, no management events.
            cfn_trail = write_trail.node.default_child
            cfn_trail.add_property_deletion_override("EventSelectors")
            cfn_trail.add_property_override("AdvancedEventSelectors", [
                {"Name": "DynamoDB item writes", "FieldSelectors": [
                    {"Field": "eventCategory", "Equals": ["Data"]},
                    {"Field": "resources.type", "Equals": ["AWS::DynamoDB::Table"]},
                    {"Field": "readOnly", "Equals": ["false"]},
                    {"Field": "resources.ARN", "Equals": [t.table_arn for t in watched]}]},
                {"Name": "S3 object writes", "FieldSelectors": [
                    {"Field": "eventCategory", "Equals": ["Data"]},
                    {"Field": "resources.type", "Equals": ["AWS::S3::Object"]},
                    {"Field": "readOnly", "Equals": ["false"]},
                    {"Field": "resources.ARN", "StartsWith": [assets.bucket_arn + "/"]}]},
            ])
            trail_queue = sqs.Queue(self, "TrailEvents", visibility_timeout=cdk.Duration.minutes(2))
            eventbridge.Rule(self, "TrailEventsRule", event_pattern=eventbridge.EventPattern(
                source=["aws.dynamodb", "aws.s3"], detail_type=["AWS API Call via CloudTrail"],
                detail={"eventCategory": ["Data"], "eventName": [
                    "PutItem", "UpdateItem", "DeleteItem", "BatchWriteItem", "TransactWriteItems",
                    "PutObject", "CopyObject", "CompleteMultipartUpload", "DeleteObject", "DeleteObjects"]}),
                targets=[targets.SqsQueue(trail_queue)])
            attribute = lambda_.Function(
                self, "Attribute", runtime=lambda_.Runtime.PYTHON_3_13, architecture=lambda_.Architecture.ARM_64,
                handler="unwrite.trail.lambda_handler", code=code, memory_size=256,
                timeout=cdk.Duration.seconds(60), environment=env)
            history.grant_read_write_data(attribute)
            attribute.add_event_source(events.SqsEventSource(
                trail_queue, batch_size=100, max_batching_window=cdk.Duration.seconds(2), max_concurrency=2))

            # Two principals for the evaluation: a cleanup script and a legacy service, both
            # writing with plain (uninstrumented) clients.
            roles = {}
            for rid in ("CleanupScriptRole", "LegacyServiceRole"):
                role = iam.Role(self, rid, assumed_by=iam.AccountRootPrincipal(),
                                max_session_duration=cdk.Duration.hours(1))
                for t in watched:
                    t.grant_read_write_data(role)
                assets.grant_read_write(role)
                roles[rid] = role

        # ---- execute: Distributed Map over a JSONL plan in S3
        bucket = s3.Bucket(self, "Plans", removal_policy=destroy, auto_delete_objects=True,
                           enforce_ssl=True, block_public_access=s3.BlockPublicAccess.BLOCK_ALL)
        executor = lambda_.Function(
            self, "Execute", runtime=lambda_.Runtime.PYTHON_3_13, architecture=lambda_.Architecture.ARM_64,
            handler="unwrite.aws.execute_handler", code=code, memory_size=512,
            timeout=cdk.Duration.minutes(5), environment=env)
        history.grant_read_write_data(executor)
        for t in watched:
            t.grant_read_write_data(executor)
        if assets is not None:
            assets.grant_read_write(executor)  # GetObject(Version), CopyObject, DeleteObject

        repair = sfn.DistributedMap(
            self, "Repair",
            item_reader=sfn.S3JsonLItemReader(bucket=bucket, key=sfn.JsonPath.string_at("$.key")),
            item_batcher=sfn.ItemBatcher(
                max_items_per_batch=25,
                batch_input={"plan_id.$": "$.plan_id", "selector.$": "$.selector", "options.$": "$.options"}),
            max_concurrency=8,  # stay under the account's Lambda concurrency (10 on new accounts)
            result_writer_v2=sfn.ResultWriterV2(bucket=bucket, prefix="results"),
        )
        apply = tasks.LambdaInvoke(self, "Apply", lambda_function=executor, payload_response_only=True,
                                   retry_on_service_exceptions=True)
        # Throttled invocations are retried with backoff instead of failing the batch.
        apply.add_retry(errors=["Lambda.TooManyRequestsException"], interval=cdk.Duration.seconds(2),
                        backoff_rate=2, max_attempts=8, jitter_strategy=sfn.JitterType.FULL)
        repair.item_processor(apply)
        machine = sfn.StateMachine(self, "RepairMachine",
                                   definition_body=sfn.DefinitionBody.from_chainable(repair),
                                   timeout=cdk.Duration.hours(1))
        bucket.grant_read_write(machine)

        out = {"HistoryTable": history.table_name, "PlansBucket": bucket.bucket_name,
               "StateMachine": machine.state_machine_arn, "CaptureFunction": capture.function_name}
        for t in watched:
            out[f"{t.node.id}Table"] = t.table_name
        if assets is not None:
            out["AssetsBucket"] = assets.bucket_name
            out["CleanupRoleArn"] = roles["CleanupScriptRole"].role_arn
            out["LegacyRoleArn"] = roles["LegacyServiceRole"].role_arn
        for k, v in out.items():
            cdk.CfnOutput(self, k, value=v)
        cdk.Tags.of(self).add("project", "unwrite")


app = cdk.App()
UnwriteStack(app, "UnwriteDemo", env=cdk.Environment(region="us-east-1"))
app.synth()
