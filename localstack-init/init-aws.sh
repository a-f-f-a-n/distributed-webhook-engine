#!/bin/bash
set -e

awslocal sqs create-queue --queue-name webhooks-queue
awslocal sqs create-queue --queue-name webhooks-dlq

awslocal dynamodb create-table \
  --table-name webhook_idempotency \
  --attribute-definitions AttributeName=pk,AttributeType=S \
  --key-schema AttributeName=pk,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST

awslocal dynamodb create-table \
  --table-name webhook_endpoints \
  --attribute-definitions AttributeName=id,AttributeType=S \
  --key-schema AttributeName=id,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST

awslocal dynamodb create-table \
  --table-name webhook_events \
  --attribute-definitions AttributeName=eventId,AttributeType=S AttributeName=status,AttributeType=S \
  --key-schema AttributeName=eventId,KeyType=HASH \
  --global-secondary-indexes '[{"IndexName":"status-index","KeySchema":[{"AttributeName":"status","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}]' \
  --billing-mode PAY_PER_REQUEST

awslocal dynamodb create-table \
  --table-name webhook_delivery_attempts \
  --attribute-definitions AttributeName=eventId,AttributeType=S AttributeName=attemptNumber,AttributeType=N \
  --key-schema AttributeName=eventId,KeyType=HASH AttributeName=attemptNumber,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST
