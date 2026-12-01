# https://github.com/F1R3FLY-io/f1r3node-client-js/blob/master/src/nodejs/client-insert-signed.js
# the logic below mostly copied from the logic of the link above

from f1r3fly.client import F1r3flyClient
from f1r3fly.crypto import PrivateKey
from f1r3fly.pb.RhoTypes_pb2 import Bundle, ETuple, Expr, GPrivate, GUnforgeable, Par

host = "localhost"
port = 40402

deploy_key = PrivateKey.generate()
timestamp = 1559156356769
nonce = 9223372036854775807
public_key = deploy_key.get_public_key()

with F1r3flyClient(host, port) as client:
    # The deploy must use this timestamp and valid-after block for the names to match.
    valid_after_block_number = client.show_blocks(1)[0].blockNumber
    ret = client.previewPrivateNames(public_key, timestamp, valid_after_block_number, 3)
    unforgeable = ret.payload.ids[0]

print(unforgeable)
data_to_sign = Par(
    exprs=[
        Expr(
            e_tuple_body=ETuple(
                ps=[
                    Par(exprs=[Expr(g_int=nonce)]),
                    Par(
                        bundles=[
                            Bundle(
                                body=Par(
                                    unforgeables=[
                                        GUnforgeable(g_private_body=GPrivate(id=unforgeable))
                                    ]
                                ),
                                writeFlag=True,
                                readFlag=False,
                            )
                        ]
                    ),
                ]
            )
        )
    ]
)
sig_array = deploy_key.sign_deterministic(data_to_sign.SerializeToString())
signature_hex = sig_array.hex()
public_key_hex = public_key.to_hex()

contract = """
    new MyContract, rs(`rho:registry:insertSigned:secp256k1`), uriOut, out(`rho:io:stdout`)
    in {{
      contract MyContract(ret) = {{
        ret!("Hello Arthur!")
      }} |
      rs!(
        "{public_key_hex}".hexToBytes(),
        ({nonce}, bundle+{{*MyContract}}),
        "{signature_hex}".hexToBytes(),
        *uriOut
      ) |
      for(@uri <- uriOut) {{
        out!(("Registered", uri))
      }}
    }}
""".format(public_key_hex=public_key_hex, nonce=nonce, signature_hex=signature_hex)

print(contract)
