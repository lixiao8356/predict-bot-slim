from __future__ import annotations

import base64
import json
from pathlib import Path

import pytest
from eth_abi import encode as abi_encode
from eth_account import Account
from eth_keys import keys as eth_keys
from eth_utils import keccak

import auth_signer as a
from auth_signer import (
    DOMAIN_FIELDS,
    LEGACY_NO_EXPIRATION,
    LEGACY_ORDER_TYPES,
    PREDICT_EXCHANGE_BY_CHAIN,
    PREDICT_EXPIRATION_SECONDS,
    PREDICT_ORDER_TYPES,
    AuthSigner,
    SignerError,
    SignerNotConfigured,
    build_order_typed_data,
    contract_for,
    hash_typed_data,
)
from tests.helpers import make_market, make_settings

TEST_PRIVATE_KEY = "0x59c6995e998f97a5a0044966f0945389dc9e86dae88c7a8412f4603b6b78690d"
TEST_ADDRESS = "0x70997970C51812dc3A010C7d01b50e0d17dc79C8"
MAKER = "0x1111111111111111111111111111111111111111"
ZERO32 = "0x" + "00" * 32


def _parts(td: dict) -> tuple[str, str, str]:
    primary = td["primaryType"]
    fields = [(f["name"], f["type"]) for f in td["types"][primary]]
    domain_fields = [(f["name"], f["type"]) for f in td["types"]["EIP712Domain"]]

    def enc(type_name, fields_, source):
        types = ["bytes32"]
        values = [keccak(text=a._type_string(type_name, fields_))]
        for name, typ in fields_:
            types.append("bytes32" if typ == "string" else typ)
            values.append(a._eip712_value(typ, source[name]))
        return keccak(abi_encode(types, values))

    dsep = enc("EIP712Domain", domain_fields, td["domain"])
    shash = enc(primary, fields, td["message"])
    digest = keccak(b"\x19\x01" + dsep + shash)
    return "0x" + dsep.hex(), "0x" + shash.hex(), "0x" + digest.hex()


def test_legacy_eip712_matches_official_test_vector():
    td = build_order_typed_data(
        "LEGACY",
        chain_id=56,
        maker=MAKER,
        token_or_position_id="1000000000000000000",
        maker_amount=4_000_000_000_000_000_000,
        taker_amount=10_000_000_000_000_000_000,
        side=0,
        salt=123456789,
        expiration=4102444800,
        fee_rate_bps=200,
    )
    type_hash = "0x" + keccak(text=a._type_string("Order", LEGACY_ORDER_TYPES)).hex()
    assert type_hash == "0xa852566c4e14d00869b6db0220888a9090a13eccdaea03713ff0a3d27bf9767c"
    dsep, shash, digest = _parts(td)
    assert dsep == "0x61e5a410200861954c73b7ec87a9054507b7b09d95035434808a719bf33bac8b"
    assert digest == "0xe6a0edf257e9904e5fd4a1b8fdc3dd092e8789c4fa596ff6275097515ee4fd34"
    assert hash_typed_data(td) == digest
    assert td["domain"] == {
        "name": "predict.fun CTF Exchange",
        "version": "1",
        "chainId": 56,
        "verifyingContract": "0x8BC070BEdAB741406F4B1Eb65A72bee27894B689",
    }
    assert td["message"]["taker"] == "0x0000000000000000000000000000000000000000"
    assert td["message"]["signatureType"] == 0
    assert td["types"]["Order"][0] == {"name": "salt", "type": "uint256"}


def test_predict_eip712_matches_official_test_vector():
    td = build_order_typed_data(
        "PREDICT",
        chain_id=56,
        maker=MAKER,
        token_or_position_id="1000000000000000000",
        maker_amount=4_000_000_000_000_000_000,
        taker_amount=10_000_000_000_000_000_000,
        side=0,
        salt=123456789,
        expiration=1800000000,
    )
    type_hash = "0x" + keccak(text=a._type_string("Order", PREDICT_ORDER_TYPES)).hex()
    assert type_hash == "0x9ab1ba8d65955fd76cf6c006a1e569783857baf3681420f06fe2b89358a7a531"
    dsep, shash, digest = _parts(td)
    assert shash == "0x77e55d846aa0d0b7969e0e4cefa01c12ed49e77b421b5289c3c4326a15330473"
    assert dsep == "0x" + keccak(
        abi_encode(
            ["bytes32", "bytes32", "bytes32", "uint256", "address"],
            [
                keccak(text=a._type_string("EIP712Domain", DOMAIN_FIELDS)),
                keccak(text="predict.fun Exchange"),
                keccak(text="1"),
                56,
                PREDICT_EXCHANGE_BY_CHAIN[56],
            ],
        )
    ).hex()
    assert digest == "0x" + keccak(b"\x19\x01" + bytes.fromhex(dsep[2:]) + bytes.fromhex(shash[2:])).hex()
    assert hash_typed_data(td) == digest
    assert td["domain"]["name"] == "predict.fun Exchange"
    assert td["domain"]["verifyingContract"] == "0x00000000009b45227835cf7dFfe6385d4EE937CC"
    assert td["message"]["builder"] == ZERO32
    assert td["message"]["expiration"] == 1800000000


def test_contract_addresses_for_both_chains():
    assert contract_for("PREDICT", 56) == "0x00000000009b45227835cf7dFfe6385d4EE937CC"
    assert contract_for("PREDICT", 97) == "0x888888aE7C528E2Cff3118c9035AF526829Ddb5D"
    assert contract_for("LEGACY", 56) == "0x8BC070BEdAB741406F4B1Eb65A72bee27894B689"
    assert contract_for("LEGACY", 56, True, False) == "0x365fb81bd4A24D6303cd2F19c349dE6894D8d58A"
    assert contract_for("LEGACY", 56, False, True) == "0x6bEb5a40C032AFc305961162d8204CDA16DECFa5"
    assert contract_for("LEGACY", 56, True, True) == "0x8A289d458f5a134bA40015085A8F50Ffb681B41d"
    assert contract_for("LEGACY", 97) == "0x2A6413639BD3d73a20ed8C95F634Ce198ABbd2d7"
    with pytest.raises(SignerError):
        contract_for("LEGACY", 1)  # type: ignore[arg-type]
    with pytest.raises(SignerError):
        contract_for("NOPE", 56)  # type: ignore[arg-type]
    with pytest.raises(SignerError):
        build_order_typed_data(
            "PREDICT", maker=MAKER, token_or_position_id="1", maker_amount=1, taker_amount=1, side=2, salt=1, expiration=1
        )


def test_hash_typed_data_rejects_malformed():
    with pytest.raises(SignerError):
        hash_typed_data({"types": {"Order": []}, "primaryType": "Missing", "domain": {}, "message": {}})
    td = build_order_typed_data(
        "PREDICT", maker=MAKER, token_or_position_id="1", maker_amount=1, taker_amount=1, side=0, salt=1, expiration=1, builder="0x1234"
    )
    with pytest.raises(SignerError):
        hash_typed_data(td)


async def test_dry_run_never_reads_private_key_or_authenticates(tmp_path):
    class ExplodingClient:
        async def get_auth_message(self, *a, **k):
            raise AssertionError("DRY_RUN 不应调用认证接口")

        async def post_auth(self, *a, **k):
            raise AssertionError("DRY_RUN 不应调用认证接口")

    settings = make_settings(tmp_path, dry_run=True, private_key="this-is-not-a-valid-private-key", wallet_address="")
    signer = AuthSigner(settings, ExplodingClient(), clock=lambda: 1000.0)
    assert signer._account is None
    assert signer.maker_address == "0x000000000000000000000000000000000000dEaD"
    assert await signer.authenticate() is None
    assert await signer.get_jwt() is None
    assert signer.start_refresh_loop() is None
    st = signer.auth_status()
    assert st["mode"] == "DRY_RUN" and st["skipped"] is True and st["authenticated"] is False
    with pytest.raises(SignerNotConfigured):
        signer.sign_typed_data_hash(build_order_typed_data(
            "PREDICT", maker=signer.maker_address, token_or_position_id="1", maker_amount=1, taker_amount=1, side=0, salt=1, expiration=1
        ))


def test_dry_run_legacy_order_body_and_placeholder_signature(tmp_path):
    signer = AuthSigner(make_settings(tmp_path), clock=lambda: 1000.0)
    market = make_market(protocol="LEGACY", yes_token_id="1000000000000000000", no_token_id="2000000000000000000")
    req = signer.build_limit_order(
        market=market,
        outcome="YES",
        side="BUY",
        price=0.40,
        qty=10.0,
        purpose="ENTRY",
        is_post_only=True,
        local_order_id="ord_legacy_1",
        now_ts=5000.0,
        salt=123456789,
    )
    assert req.exchange_path == "/v1/orders"
    assert req.local_order_id == "ord_legacy_1"
    assert req.simulated is True and req.is_post_only is True
    assert req.signature == "0x" + "00" * 65
    assert req.order_hash == hash_typed_data(req.typed_data)
    assert req.expiration == LEGACY_NO_EXPIRATION
    assert req.price == 0.40 and req.qty == 10.0 and req.notional_usdt == 4.0
    body = req.request_body
    assert set(body) == {"data"}
    data = body["data"]
    assert set(data) == {"order", "pricePerShare", "strategy", "isPostOnly", "selfTradePrevention"}
    assert data["pricePerShare"] == "400000000000000000"
    assert data["strategy"] == "LIMIT"
    assert data["isPostOnly"] is True
    assert data["selfTradePrevention"] == "CANCEL_MAKER"
    order = data["order"]
    assert order["hash"] == req.order_hash
    assert order["salt"] == "123456789"
    assert order["maker"] == signer.maker_address and order["signer"] == signer.maker_address
    assert order["taker"] == "0x0000000000000000000000000000000000000000"
    assert order["tokenId"] == "1000000000000000000"
    assert order["makerAmount"] == "4000000000000000000"
    assert order["takerAmount"] == "10000000000000000000"
    assert order["expiration"] == str(LEGACY_NO_EXPIRATION)
    assert order["nonce"] == "0" and order["feeRateBps"] == "0" and order["side"] == 0 and order["signatureType"] == 0
    assert order["signature"] == req.signature
    # typed_data 中 maker/expiration 类型
    assert req.typed_data["domain"]["verifyingContract"] == contract_for("LEGACY", 56)
    assert req.typed_data["message"]["maker"] == signer.maker_address


def test_dry_run_predict_order_body_and_rounding(tmp_path):
    signer = AuthSigner(make_settings(tmp_path), clock=lambda: 1000.0)
    market = make_market(
        protocol="PREDICT",
        yes_token_id="111",
        no_token_id="222",
        decimal_precision=2,
        fee_rate_bps=150,
    )
    req = signer.build_limit_order(
        market=market,
        outcome="NO",
        side="SELL",
        price=0.456,
        qty=9.259,
        purpose="TP1",
        is_post_only=False,
        local_order_id="ord_predict_1",
        now_ts=5000.0,
        salt=42,
    )
    assert req.exchange_path == "/v2/orders"
    assert req.price == 0.45  # 向下取整到 2 位
    assert req.qty == 9.25  # 向下取整到 0.01 份
    assert req.signature == "0x" + "00" * 65
    assert req.expiration == 5000 + PREDICT_EXPIRATION_SECONDS
    assert req.order_hash == hash_typed_data(req.typed_data)
    body = req.request_body
    assert set(body) == {"order", "price", "timeInForce", "isPostOnly", "selfTradePrevention"}
    assert body["price"] == "450000000000000000"
    assert body["timeInForce"] == "GTD" and body["isPostOnly"] is False and body["selfTradePrevention"] == "CANCEL_MAKER"
    order = body["order"]
    assert set(order) == {"salt", "maker", "positionId", "makerAmount", "takerAmount", "side", "expiration", "builder", "signature", "hash"}
    assert order["salt"] == "42" and order["positionId"] == "222" and order["side"] == 1
    assert order["builder"] is None
    assert order["makerAmount"] == "9250000000000000000"  # SELL: 卖出份数
    assert order["takerAmount"] == "4162500000000000000"  # SELL: 获得 USDT
    assert order["expiration"] == 5000 + PREDICT_EXPIRATION_SECONDS
    assert order["hash"] == req.order_hash and order["signature"] == req.signature
    # feeRateBps 不进入 PREDICT typed data
    assert req.typed_data["domain"]["name"] == "predict.fun Exchange"
    assert "feeRateBps" not in req.typed_data["message"]


def test_entry_buy_must_be_post_only_and_invalid_inputs_rejected(tmp_path):
    signer = AuthSigner(make_settings(tmp_path), clock=lambda: 1000.0)
    market = make_market(protocol="PREDICT")
    with pytest.raises(SignerError, match="isPostOnly"):
        signer.build_limit_order(
            market=market, outcome="YES", side="BUY", price=0.30, qty=5.0, purpose="ENTRY", is_post_only=False
        )
    with pytest.raises(SignerError):
        signer.build_limit_order(market=market, outcome="MAYBE", side="BUY", price=0.30, qty=5.0, purpose="ENTRY", is_post_only=True)
    with pytest.raises(SignerError):
        signer.build_limit_order(market=market, outcome="YES", side="HOLD", price=0.30, qty=5.0, purpose="ENTRY", is_post_only=True)
    with pytest.raises(SignerError):
        signer.build_limit_order(market=market, outcome="YES", side="BUY", price=1.0, qty=5.0, purpose="ENTRY", is_post_only=True)
    with pytest.raises(SignerError):
        signer.build_limit_order(market=market, outcome="YES", side="BUY", price=0.30, qty=0.001, purpose="ENTRY", is_post_only=True)
    # 默认入场价 0.27、预算 5 USDT => 18.51 份
    req = signer.build_limit_order(market=market, outcome="YES", side="BUY", price=0.27, qty=18.51, purpose="ENTRY", is_post_only=True)
    assert req.request_body["order"]["makerAmount"] == "4997700000000000000"
    assert req.request_body["order"]["takerAmount"] == "18510000000000000000"


def test_live_signer_signs_eip712_and_recovers_maker(tmp_path):
    settings = make_settings(tmp_path, dry_run=False, api_key="test-key", private_key=TEST_PRIVATE_KEY)
    signer = AuthSigner(settings, clock=lambda: 1000.0)
    assert signer.maker_address == TEST_ADDRESS
    for protocol, token in (("LEGACY", "123456"), ("PREDICT", "654321")):
        market = make_market(protocol=protocol, yes_token_id=token, no_token_id="999")
        req = signer.build_limit_order(
            market=market, outcome="YES", side="BUY", price=0.27, qty=18.51, purpose="ENTRY", is_post_only=True, now_ts=2000.0, salt=7
        )
        assert req.simulated is False
        sig = bytes.fromhex(req.signature[2:])
        assert len(sig) == 65 and sig != b"\x00" * 65
        v = sig[64] - 27 if sig[64] >= 27 else sig[64]
        recovered = eth_keys.Signature(signature_bytes=sig[:64] + bytes([v])).recover_public_key_from_msg_hash(
            bytes.fromhex(req.order_hash[2:])
        )
        assert recovered.to_checksum_address() == TEST_ADDRESS
        assert req.request_body.get("data", req.request_body)["order"]["signature"] == req.signature
        assert req.request_body.get("data", req.request_body)["order"]["hash"] == req.order_hash
        assert req.order_hash == hash_typed_data(req.typed_data)


def test_live_signer_requires_valid_private_key(tmp_path):
    with pytest.raises(SignerNotConfigured):
        AuthSigner(make_settings(tmp_path, dry_run=False, private_key=""))
    with pytest.raises(SignerNotConfigured) as excinfo:
        AuthSigner(make_settings(tmp_path, dry_run=False, private_key="0xdeadbeef"))
    assert "deadbeef" not in str(excinfo.value)  # 异常信息不泄露私钥


def test_live_signer_validates_optional_wallet_address(tmp_path):
    # 地址与私钥不区分大小写匹配时通过
    signer = AuthSigner(
        make_settings(tmp_path, dry_run=False, private_key=TEST_PRIVATE_KEY, wallet_address=TEST_ADDRESS.lower())
    )
    assert signer.maker_address == TEST_ADDRESS and signer.signer_address == TEST_ADDRESS
    # 不匹配的地址：启动即失败（避免把订单签给错误钱包的预期），不回显私钥或地址
    with pytest.raises(SignerNotConfigured) as excinfo:
        AuthSigner(
            make_settings(
                tmp_path,
                dry_run=False,
                private_key=TEST_PRIVATE_KEY,
                wallet_address="0x0000000000000000000000000000000000000001",
            )
        )
    msg = str(excinfo.value)
    assert "PREDICT_WALLET_ADDRESS" in msg and "不一致" in msg
    assert TEST_PRIVATE_KEY not in msg and TEST_ADDRESS not in msg
    # 格式非法同样拒绝
    with pytest.raises(SignerNotConfigured, match="格式无效"):
        AuthSigner(make_settings(tmp_path, dry_run=False, private_key=TEST_PRIVATE_KEY, wallet_address="not-an-address"))
    # DRY_RUN 不读取私钥，也不因展示地址非法而失败（忽略并回退到占位地址）
    dry = AuthSigner(
        make_settings(tmp_path, dry_run=True, private_key="invalid", wallet_address="not-an-address")
    )
    assert dry.maker_address == "0x000000000000000000000000000000000000dEaD"


class _FakeAuthClient:
    def __init__(self, token_exp: float):
        self.token_exp = token_exp
        self.message_calls = 0
        self.auth_calls = 0

    async def get_auth_message(self):
        self.message_calls += 1
        return {"data": {"message": "Predict login nonce: hello"}}

    async def post_auth(self, payload):
        self.auth_calls += 1
        assert payload["signer"] == TEST_ADDRESS
        assert payload["message"] == "Predict login nonce: hello"
        assert payload["signature"].startswith("0x") and len(payload["signature"]) == 132
        header = base64.urlsafe_b64encode(json.dumps({"exp": int(self.token_exp), "sub": "x", "jti": self.auth_calls}).encode()).decode().rstrip("=")
        return {"data": {"token": f"eyJhbGciOiJub25lIn0.{header}.sig"}}


async def test_live_jwt_login_caches_and_refreshes(tmp_path):
    now = [1000.0]
    settings = make_settings(tmp_path, dry_run=False, api_key="test-key", private_key=TEST_PRIVATE_KEY)
    fake = _FakeAuthClient(token_exp=5000.0)
    signer = AuthSigner(settings, fake, clock=lambda: now[0])
    assert signer.jwt is None
    token = await signer.authenticate()
    assert token and fake.message_calls == 1 and fake.auth_calls == 1
    assert signer.auth_status()["authenticated"] is True
    # 有效期内直接复用
    assert await signer.get_jwt() == token
    assert fake.auth_calls == 1
    # 进入 300 秒刷新边距内：自动重新认证
    now[0] = 4800.0
    token2 = await signer.get_jwt()
    assert token2 != token and fake.auth_calls == 2
    # 显式失效 + force 刷新
    signer.invalidate_jwt()
    assert signer.jwt is None
    token3 = await signer.get_jwt()
    assert token3 != token2 and fake.auth_calls == 3
    # 401 强制刷新调用
    token4 = await signer.get_jwt(force_refresh=True)
    assert token4 != token3 and fake.auth_calls == 4
    # 后台刷新循环启动/停止不泄漏任务
    task = signer.start_refresh_loop()
    assert task is not None and not task.done()
    await signer.stop_refresh_loop()
    assert task.cancelled() or task.done()
    assert signer.auth_status()["authenticated"] is True


async def test_live_jwt_login_errors_do_not_expose_secret(tmp_path):
    class BadClient:
        async def get_auth_message(self):
            return {"data": {}}

        async def post_auth(self, payload):
            raise AssertionError("不应调用")

    signer = AuthSigner(make_settings(tmp_path, dry_run=False, api_key="test-key", private_key=TEST_PRIVATE_KEY), BadClient())
    with pytest.raises(SignerError, match="data.message"):
        await signer.authenticate()
    assert signer.auth_status()["authenticated"] is False
    assert signer.auth_status()["error"] is not None
    assert TEST_PRIVATE_KEY not in (signer.auth_status()["error"] or "")

    class NoTokenClient(BadClient):
        async def get_auth_message(self):
            return {"data": {"message": "msg"}}

        async def post_auth(self, payload):
            return {"data": {"expiresAt": 1234567890000}}

    signer2 = AuthSigner(make_settings(tmp_path, dry_run=False, api_key="test-key", private_key=TEST_PRIVATE_KEY), NoTokenClient())
    with pytest.raises(SignerError, match="data.token"):
        await signer2.authenticate()
