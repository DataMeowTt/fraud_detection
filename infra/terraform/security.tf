# Inbound: only instances of this SG talk to each other. Admin UIs go through SSM port-forwarding.
# The Kafka EXTERNAL listener (var.kafka_external_port) is opened for the operator's current IP by
# scripts/up.sh and closed by scripts/down.sh. Rules are separate resources so Terraform never
# removes the rule those scripts add.

resource "aws_security_group" "stack" {
  name        = "${var.project}-stack"
  description = "fraud-detection instances"
  vpc_id      = aws_vpc.main.id
  tags        = { Name = "${var.project}-stack" }
}

resource "aws_vpc_security_group_ingress_rule" "self" {
  security_group_id            = aws_security_group.stack.id
  referenced_security_group_id = aws_security_group.stack.id
  ip_protocol                  = "-1"
  description                  = "instances of this SG"
}

resource "aws_vpc_security_group_egress_rule" "all" {
  security_group_id = aws_security_group.stack.id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "-1"
  description       = "egress"
}
