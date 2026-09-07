# Four-node local testnet

The `local` chain contains four equal-weight SDF/GRANDPA authorities: Alice, Bob, Charlie and
Dave. Build the node after changing the runtime:

```sh
cargo build --release -p solochain-template-node
```

Reset one node database and recreate its persistent consensus and libp2p keys by specifying the
identity:

```sh
./templates/solochain/scripts/reset-local-testnet.sh alice
./templates/solochain/scripts/reset-local-testnet.sh bob
./templates/solochain/scripts/reset-local-testnet.sh charlie
./templates/solochain/scripts/reset-local-testnet.sh dave
```

This inserts each development identity's Aura/SDF (`aura`, sr25519) key and GRANDPA (`gran`,
ed25519) voting key. The `//Alice` through `//Dave` identities are deterministic development keys;
resetting recreates the same identities in fresh keystores.

Open four terminals and start one validator in each terminal:

```sh
# terminal 1
./templates/solochain/scripts/start-local-testnet.sh alice

# terminal 2
./templates/solochain/scripts/start-local-testnet.sh bob

# terminal 3
./templates/solochain/scripts/start-local-testnet.sh charlie

# terminal 4
./templates/solochain/scripts/start-local-testnet.sh dave
```

Each script remains in the foreground and only stops its own node when interrupted. Node output is
shown directly in that terminal. Alice is the fixed bootnode; initialize Alice before starting any
of the other three nodes.

| Node | P2P | RPC | Prometheus |
| --- | ---: | ---: | ---: |
| Alice | 30333 | 9944 | 9615 |
| Bob | 30334 | 9945 | 9616 |
| Charlie | 30335 | 9946 | 9617 |
| Dave | 30336 | 9947 | 9618 |

Set `SOLOCHAIN_NODE_BINARY` to use another compiled binary and `SOLOCHAIN_DATA_ROOT` to use another
data directory. Arguments after the identity are forwarded to that node, for example:

```sh
./templates/solochain/scripts/start-local-testnet.sh alice --log sdf=debug,grandpa=debug
```
