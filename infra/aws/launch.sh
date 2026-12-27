#!/usr/bin/env bash
# Phase 7, AWS subset, step 1 of 3. Run on YOUR machine (Git Bash, Linux or macOS) with the AWS CLI
# configured (`aws configure`). Creates, all tagged Project=reservation-platform:
#   - a key pair (private key saved to infra/aws/.state/rp-key.pem, never committed)
#   - a security group that lets ONLY your current public IP reach port 22 (ssh) and 8080 (gateway)
#   - ONE EC2 instance: Ubuntu 24.04, x86_64, 20 GB gp3 disk
#
#   AWS_REGION=eu-central-1 infra/aws/launch.sh
#   INSTANCE_TYPE=t3.micro (default). Pick a type your account's console marks "Free tier eligible";
#   it must be x86_64 (t2/t3), because the images are built on an x86 laptop.
#
# COSTS: whatever is not covered by your free tier is billed while the instance exists, including
# the public IPv4 address. Run infra/aws/teardown.sh as soon as you are done.
set -euo pipefail

: "${AWS_REGION:?set AWS_REGION, e.g. AWS_REGION=eu-central-1}"
INSTANCE_TYPE="${INSTANCE_TYPE:-t3.micro}"
NAME=reservation-platform
STATE="$(cd "$(dirname "$0")" && pwd)/.state"
TAGS="ResourceType=%s,Tags=[{Key=Project,Value=$NAME},{Key=Name,Value=$NAME}]"
export AWS_REGION

if [ -f "$STATE/instance-id" ]; then
  echo "An instance is already recorded in $STATE/instance-id. Run teardown.sh first." >&2
  exit 1
fi
mkdir -p "$STATE"

MY_IP="$(curl -fsS https://checkip.amazonaws.com | tr -d '[:space:]')"
echo "Your public IP: $MY_IP (only this address will be allowed in)"

echo "Key pair..."
aws ec2 create-key-pair --key-name "$NAME" --key-type ed25519 \
  --tag-specifications "$(printf "$TAGS" key-pair)" \
  --query KeyMaterial --output text > "$STATE/rp-key.pem"
chmod 600 "$STATE/rp-key.pem"

echo "Security group..."
VPC_ID="$(aws ec2 describe-vpcs --filters Name=is-default,Values=true --query 'Vpcs[0].VpcId' --output text)"
SG_ID="$(aws ec2 create-security-group --group-name "$NAME" --description "reservation-platform demo" \
  --vpc-id "$VPC_ID" --tag-specifications "$(printf "$TAGS" security-group)" --query GroupId --output text)"
echo "$SG_ID" > "$STATE/sg-id"
aws ec2 authorize-security-group-ingress --group-id "$SG_ID" --protocol tcp --port 22 --cidr "$MY_IP/32" > /dev/null
aws ec2 authorize-security-group-ingress --group-id "$SG_ID" --protocol tcp --port 8080 --cidr "$MY_IP/32" > /dev/null

echo "Instance ($INSTANCE_TYPE)..."
AMI_ID="$(aws ssm get-parameter \
  --name /aws/service/canonical/ubuntu/server/24.04/stable/current/amd64/hvm/ebs-gp3/ami-id \
  --query Parameter.Value --output text)"
INSTANCE_ID="$(aws ec2 run-instances --image-id "$AMI_ID" --instance-type "$INSTANCE_TYPE" \
  --key-name "$NAME" --security-group-ids "$SG_ID" --count 1 \
  --block-device-mappings 'DeviceName=/dev/sda1,Ebs={VolumeSize=20,VolumeType=gp3,DeleteOnTermination=true}' \
  --tag-specifications "$(printf "$TAGS" instance)" "$(printf "$TAGS" volume)" \
  --query 'Instances[0].InstanceId' --output text)"
echo "$INSTANCE_ID" > "$STATE/instance-id"
echo "$AWS_REGION" > "$STATE/region"

aws ec2 wait instance-running --instance-ids "$INSTANCE_ID"
PUBLIC_IP="$(aws ec2 describe-instances --instance-ids "$INSTANCE_ID" \
  --query 'Reservations[0].Instances[0].PublicIpAddress' --output text)"
echo "$PUBLIC_IP" > "$STATE/public-ip"

echo
echo "Instance $INSTANCE_ID is running at $PUBLIC_IP."
echo "Next: infra/aws/deploy.sh   (when finished: infra/aws/teardown.sh)"
