import { ApiPromise, Keyring, WsProvider } from "@polkadot/api";

const rpcUrl = process.argv[2] ?? "ws://127.0.0.1:9944";
const unit = "1000000000000";

const api = await ApiPromise.create({
  provider: new WsProvider(rpcUrl),
  signedExtensions: {
    AuthorizeCall: { extrinsic: {}, payload: {} },
  },
});
const keyring = new Keyring({ type: "sr25519" });
const alice = keyring.addFromUri("//Alice");
const bob = keyring.addFromUri("//Bob");

let aliceNonce = (await api.rpc.system.accountNextIndex(alice.address)).toNumber();
let bobNonce = (await api.rpc.system.accountNextIndex(bob.address)).toNumber();
let aliceToBob = true;
let submitted = 0;

console.log(`connected to ${rpcUrl}; continuously transferring 1 UNIT between Alice and Bob`);

process.on("SIGINT", async () => {
  await api.disconnect();
  process.exit(0);
});

while (true) {
  const sender = aliceToBob ? alice : bob;
  const destination = aliceToBob ? bob : alice;
  const nonce = aliceToBob ? aliceNonce : bobNonce;

  try {
    await api.tx.balances
      .transferKeepAlive(destination.address, unit)
      .signAndSend(sender, { nonce });

    if (aliceToBob) {
      aliceNonce += 1;
    } else {
      bobNonce += 1;
    }
    aliceToBob = !aliceToBob;
    submitted += 1;

    if (submitted % 1000 === 0) {
      console.log(`submitted ${submitted} transfers`);
    }
  } catch (error) {
    console.error(`submit failed: ${error}`);
    if (aliceToBob) {
      aliceNonce = (await api.rpc.system.accountNextIndex(alice.address)).toNumber();
    } else {
      bobNonce = (await api.rpc.system.accountNextIndex(bob.address)).toNumber();
    }
  }
}
