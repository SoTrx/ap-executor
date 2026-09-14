// Consul service definition for the generic "Magic Operator", loaded by a
// plain Consul client agent (`agent -client -config-dir=...`) via the
// e2e-consul-agent-op container in e2e/docker-compose.yml. The name is the
// slug of the AP node's "Magic Operator" properties.name, which is what
// ap-management's MAGIC_OPERATOR_NAME defaults to.
service {
  name    = "magic-operator"
  id      = "magic-operator"
  address = "e2e-magic-op"
  port    = 8000

  meta = {
    version = "1.0.0"
  }

  check {
    http                              = "http://e2e-magic-op:8000/health"
    interval                          = "10s"
    timeout                           = "5s"
    deregister_critical_service_after = "1m"
  }
}
