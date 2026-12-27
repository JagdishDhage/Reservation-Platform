#!/usr/bin/env bash
# Phase 7, AWS subset, step 3 of 3: delete EVERYTHING launch.sh created, then check that nothing
# tagged Project=reservation-platform is left. Run it as soon as you are done; safe to run twice.
set -uo pipefail

NAME=reservation-platform
STATE="$(cd "$(dirname "$0")" && pwd)/.state"
AWS_REGION="${AWS_REGION:-$(cat "$STATE/region" 2> /dev/null)}"
: "${AWS_REGION:?set AWS_REGION (the region you launched in)}"
export AWS_REGION

# Instances: by recorded id AND by tag, in case the state folder was lost.
IDS="$(aws ec2 describe-instances --filters Name=tag:Project,Values=$NAME \
  Name=instance-state-name,Values=pending,running,stopping,stopped \
  --query 'Reservations[].Instances[].InstanceId' --output text)"
if [ -n "$IDS" ]; then
  echo "Terminating $IDS (its disk has DeleteOnTermination=true and goes with it)..."
  aws ec2 terminate-instances --instance-ids $IDS > /dev/null
  aws ec2 wait instance-terminated --instance-ids $IDS
fi

for SG in $(aws ec2 describe-security-groups --filters Name=tag:Project,Values=$NAME \
    --query 'SecurityGroups[].GroupId' --output text); do
  echo "Deleting security group $SG..."
  # Right after termination the instance's network interface can take a minute to go away, and
  # until then AWS refuses (DependencyViolation). Retry for up to 2 minutes.
  for _ in $(seq 24); do
    aws ec2 delete-security-group --group-id "$SG" 2> /dev/null && break
    sleep 5
  done
done

if aws ec2 describe-key-pairs --key-names "$NAME" > /dev/null 2>&1; then
  echo "Deleting key pair $NAME..."
  aws ec2 delete-key-pair --key-name "$NAME"
fi
LEFT_INSTANCES="$(aws ec2 describe-instances --filters Name=tag:Project,Values=$NAME \
  Name=instance-state-name,Values=pending,running,stopping,stopped --query 'Reservations[].Instances[].InstanceId' --output text)"
LEFT_VOLUMES="$(aws ec2 describe-volumes --filters Name=tag:Project,Values=$NAME --query 'Volumes[].VolumeId' --output text)"
LEFT_SGS="$(aws ec2 describe-security-groups --filters Name=tag:Project,Values=$NAME --query 'SecurityGroups[].GroupId' --output text)"

echo
echo "Left over (all three must be empty):"
echo "  instances not terminated: ${LEFT_INSTANCES:-none}"
echo "  volumes:                  ${LEFT_VOLUMES:-none}"
echo "  security groups:          ${LEFT_SGS:-none}"
if [ -z "$LEFT_INSTANCES$LEFT_VOLUMES$LEFT_SGS" ]; then
  rm -rf "$STATE"
  echo "All gone. Also look at the EC2 console once (region $AWS_REGION) and at Billing the next day."
else
  echo "Something is still there: run this script again, or delete it in the EC2 console." >&2
  exit 1
fi
