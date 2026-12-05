# Configure the Assignment 3 Application Load Balancer

Use the AWS Console in **US West (Oregon), us-west-2**. Look for an existing A3-dedicated Application Load Balancer and target group first. Preserve any Assignment 2 load balancer, listeners, rules, and registered targets. No A3 ALB or target configuration was queried or modified during SSH deployment because the AWS CLI credentials were unavailable.

| Console setting | Value |
| --- | --- |
| Load balancer | Application Load Balancer. Use internet-facing IPv4 for a load client on the public internet. |
| Network | VPC `vpc-00fc00e5be324aeb1`. Choose `subnet-00958d14491251d3f` in `us-west-2a` and `subnet-0984c972334597926` in `us-west-2b` if the console confirms both are suitable public ALB subnets. Each selected subnet needs an internet gateway route for an internet-facing ALB, at least a /27 CIDR and at least eight free addresses. If either identified subnet is private, use the existing public subnet for that AZ in this VPC. The targets can still remain in their current subnets. |
| Listener | HTTP `80` forwards the A3 traffic to the instance target group. On a shared authorized listener, add a `/server-v2/*` rule for that target group only if the rule does not overlap an active application. If using an existing certificate and domain, use HTTPS `443` with that certificate and redirect HTTP `80` to HTTPS. |
| Target group | Target type `Instances`, protocol `HTTP`, port `8080`, protocol version `HTTP1`, VPC `vpc-00fc00e5be324aeb1`. Register `i-0d702ca66b7832ef6` (Ingest 1) and `i-0083b51aece3b1e2c` (Ingest 2) on port `8080`. |
| Health checks | HTTP, traffic port `8080`, path `/server-v2/health`, success code `200`, 30-second interval, 5-second timeout, healthy threshold 2, unhealthy threshold 3. |
| Affinity and timeout | Enable duration-based `lb_cookie` stickiness for 300 seconds. Set load-balancer idle timeout to 120 seconds. Standard HTTP upgrade serves the WebSocket on the same listener. |
| ALB security group | In EC2, open Ingest security group `sg-09576c2e1b8598379`, find its existing inbound TCP `8080` rule, and attach the **source security group from that rule** to the ALB. The source ID requires Console visibility. This ALB group should allow inbound TCP `80` from the authorized load-client CIDRs (and `443` if using HTTPS) and allow outbound TCP `8080` to the Ingest security group. Keep PostgreSQL, RabbitMQ, and direct Tomcat access restricted. |

Wait for both registered targets to show **Healthy**. Then run the following against the ALB DNS name (or the certificate's hostname for HTTPS). Open the WebSocket with the same host using `ws://` for HTTP or `wss://` for HTTPS at `/server-v2/leaderboard`. Use the server ID in the health response and the target group view to check that both targets are serving. Duration-based cookies can pin a client to one target.

```bash
curl --fail --show-error 'http://ALB_DNS_NAME/server-v2/health'
curl --fail --show-error 'http://ALB_DNS_NAME/server-v2/skiers/42/stats'
```

[Create an Application Load Balancer](https://docs.aws.amazon.com/elasticloadbalancing/latest/application/create-application-load-balancer.html) · [Target group health checks](https://docs.aws.amazon.com/elasticloadbalancing/latest/application/target-group-health-checks.html) · [Project ALB settings](../../../deployment/INGEST_WEBSOCKETS.md)
