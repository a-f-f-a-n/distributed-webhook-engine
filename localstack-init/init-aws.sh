#!/bin/bash
set -e

awslocal sqs create-queue --queue-name webhooks-queue
awslocal sqs create-queue --queue-name webhooks-dlq
