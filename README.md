# crashout

Adversarial network client for reproducing unfavorable network conditions, to
identify crashes and deadlock conditions.

An `ip:port` argument is required to specify the target. By default, the client
opens a large number of connections and keeps them open for as long as possible.
This deliberately occupies the daemon's memory and file descriptor resources,
exercising its ability to handle resource pressure.

## Scripting

The client accepts yaml with a list of sequential instructions for the
connection.

```yaml
steps:
  # Send a string
  - send: "Hello"
  # Throttle the write speed to 1 byte every 2 seconds
  # Always relative to the current stream, so doing this before or after TLS matters
  - throttle:
      writes:
        bytes: 1
        sec: 2
  # Initiate a TLS handshake with the specified SNI
  - tls:
      sni: "example.com"
  # Receive an exact pattern, otherwise close the connection
  - recv:
      exact: "HTTP/1.1 200"
  # Remove the most recently added throttle, leaves all previous throttles intact
  # Does nothing if there is no active throttle
  - unthrottle:
  # Receive until a specific sequence/pattern is found, or the connection is closed
  - recv:
      until: "\r\n\r\n"
  # Send a FIN packet, to notify we are done sending data
  - shutdown:
  # Sleep for a specified duration
  - sleep:
      sec: 1
      ms: 500
  # Close the connection immediately
  - disconnect:
```

## Examples

### Test against a naive TCP echo server

```sh
cargo run --example echo -- 127.0.0.1:12345

crashout 127.0.0.1:12345
```

### Test with a custom rlimit

```sh
cargo run --example echo-adv -- 127.0.0.1:12345 -n 512 --rlimit

crashout 127.0.0.1:12345
```

### Test with a accept() retry delay (100ms)

```sh
cargo run --example echo-adv -- 127.0.0.1:12345 -n 512 --rlimit --delay 100

crashout 127.0.0.1:12345
```

### Test with a read timeout (10s)

```sh
cargo run --example echo-adv -- 127.0.0.1:12345 -n 512 --rlimit --read-timeout 10

crashout 127.0.0.1:12345
```

## Test with TLS
```sh
cargo run --example tls -- 127.0.0.1:12345

crashout -T 127.0.0.1:12345
```

## License

`AGPL-3.0-or-later`
