# crashout

Adversarial network client for reproducing unfavorable network conditions, to
identify crashes and deadlock conditions.

An `ip:port` argument is required to specify the target. By default, the client
opens a large number of connections and keeps them open for as long as possible.
This deliberately occupies the daemon's memory and file descriptor resources,
exercising its ability to handle resource pressure.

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

## License

`AGPL-3.0-or-later`
