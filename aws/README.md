# Sydney ECS template

Use this template in ap-southeast-2. An existing VPC, private subnets with ECR/CloudWatch access, security group, EFS mount targets and an access point owned by UID 10001 are required. Supply scoped ECS execution and task roles. The task role needs mount and write permission on the designated EFS access point. The single ECS task has a stop-before-start update policy because it owns the journal. Use a private, authenticated caller boundary.

The initial stack can create the ECR repository and supporting resources with an empty ImageUri. Build and push the image, then update the stack with the ECR digest URI. The template is locally retained and has not been deployed or validated against AWS.
