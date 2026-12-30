"""Predict.fun 鉴权与 EIP-712 订单签名适配器。

安全约定：
- PREDICT_API_KEY / PREDICT_PRIVATE_KEY 只来自环境变量 / .env，本模块不会打印或持久化它们。
- DRY_RUN=true 时绝不读取私钥、绝不做真实签名、绝不发单；仅构造带占位签名的请求结构并本地模拟。
- DRY_RUN=false 时：
  1) GET /v1/auth/message -> EIP-191 personal_sign -> POST /v1/auth 换取 JWT，并后台定时刷新；
  2) 支持两类协议订单：
     - LEGACY : domain "predict.fun CTF Exchange"，POST /v1/orders
     - PREDICT: domain "predict.fun Exchange"     ，POST /v2/orders
  3) 入场单强制 isPostOnly=True（Maker 保护），由引擎传入。
"""
from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import logging
import re
import secrets
import time
import uuid
from decimal import Decimal, ROUND_DOWN
from typing import Any, Literal

from eth_account import Account
from eth_account.messages import encode_defunct
from eth_abi import encode as abi_encode
from eth_utils import keccak, to_checksum_address

from config import Settings
from models import Market, OrderRequest, Protocol

logger = logging.getLogger("predict.auth")

ZERO_ADDRESS = "0x0000000000000000000000000000000000000000"
ZERO_HASH = "0x" + "00" * 32
LEGACY_NO_EXPIRATION = 4102444800  # 2100-01-01，官方文档：不过期限价单
PREDICT_EXPIRATION_SECONDS = 24 * 60 * 60  # 官方允许 2 分钟 ~ 30 天

PROTOCOL_NAME_LEGACY = "predict.fun CTF Exchange"
PROTOCOL_NAME_PREDICT = "predict.fun Exchange"
PROTOCOL_VERSION = "1"

# 官方文档：Legacy protocol / Order signing 的 exchange 合约地址
# 键为 (is_neg_risk, is_yield_bearing) 元组，值为交换合约地址
LEGACY_EXCHANGE_BY_CHAIN: dict[int, dict[tuple[bool, bool], str]] = {
    56: {
        (False, False): "0x8BC070BEdAB741406F4B1Eb65A72bee27894B689",
        (True, False): "0x365fb81bd4A24D6303cd2F19c349dE6894D8d58A",
        (False, True): "0x6bEb5a40C032AFc305961162d8204CDA16DECFa5",
        (True, True): "0x8A289d458f5a134bA40015085A8F50Ffb681B41d",
    },
    97: {
        (False, False): "0x2A6413639BD3d73a20ed8C95F634Ce198ABbd2d7",
        (True, False): "0xd690b2bd441bE36431F6F6639D7Ad351e7B29680",
        (False, True): "0x8a6B4Fa700A1e310b106E7a48bAFa29111f66e89",
        (True, True): "0x95D5113bc50eD201e319101bbca3e0E250662fCC",
    },
}

# 可选的显式配置覆盖：允许用户提供自己的 ConditionalTokens (ERC-1155) 地址
# 这些地址将优先于 LEGACY_EXCHANGE_BY_CHAIN 中的官方地址使用
# 格式: {chain_id: {"usdt": "0x...", "exchange": "0x..."}}
# 若留空（默认），则使用 LEGACY_EXCHANGE_BY_CHAIN 中的官方地址
LEGACY_CONDITIONALTOKEN_OVERRIDES: dict[int, dict[str, str]] = {}

# 官方文档：Predict protocol / Deployed contracts 的 Exchange 合约地址
PREDICT_EXCHANGE_BY_CHAIN: dict[int, str] = {
    56: "0x00000000009b45227835cf7dFfe6385d4EE937CC",
    97: "0x888888aE7C528E2Cff3118c9035AF526829Ddb5D",
}

LEGACY_ORDER_TYPES: list[tuple[str, str]] = [
    ("salt", "uint256"),
    ("maker", "address"),
    ("signer", "address"),
    ("taker", "address"),
    ("tokenId", "uint256"),
    ("makerAmount", "uint256"),
    ("takerAmount", "uint256"),
    ("expiration", "uint256"),
    ("nonce", "uint256"),
    ("feeRateBps", "uint256"),
    ("side", "uint8"),
    ("signatureType", "uint8"),
]

PREDICT_ORDER_TYPES: list[tuple[str, str]] = [
    ("salt", "uint256"),
    ("maker", "address"),
    ("positionId", "uint256"),
    ("makerAmount", "uint256"),
    ("takerAmount", "uint256"),
    ("side", "uint8"),
    ("expiration", "uint256"),
    ("builder", "bytes32"),
]

DOMAIN_FIELDS: list[tuple[str, str]] = [
    ("name", "string"),
    ("version", "string"),
    ("chainId", "uint256"),
    ("verifyingContract", "address"),
]

PAPER_MAKER_ADDRESS = "0x000000000000000000000000000000000000dead"
WEI = 10**18
SHARE_STEP = Decimal("0.01")


class SignerError(RuntimeError):
    pass


class SignerNotConfigured(SignerError):
    pass


def _hex0x(value: Any) -> str:
    if isinstance(value, str):
        return value if value.startswith("0x") else "0x" + value
    text = value.hex()
    return text if text.startswith("0x") else "0x" + text


def _type_string(name: str, fields: list[tuple[str, str]] | list[dict[str, str]]) -> str:
    parts: list[str] = []
    for item in fields:
        if isinstance(item, dict):
            parts.append(f"{item['type']} {item['name']}")
        else:
            parts.append(f"{item[1]} {item[0]}")
    return f"{name}({','.join(parts)})"


def _eip712_value(abi_type: str, value: Any) -> Any:
    if abi_type == "string":
        return keccak(text=str(value))
    if abi_type == "bytes32":
        if isinstance(value, (bytes, bytearray)):
            raw = bytes(value)
        else:
            raw = bytes.fromhex(str(value)[2:] if str(value).startswith("0x") else str(value))
        if len(raw) != 32:
            raise SignerError("bytes32 字段长度必须为 32 字节")
        return raw
    if abi_type == "address":
        return to_checksum_address(str(value))
    if abi_type.startswith("uint") or abi_type.startswith("int"):
        if isinstance(value, str):
            return int(value, 16) if value.startswith("0x") else int(value)
        return int(value)
    if abi_type == "bool":
        return bool(value)
    if abi_type == "bytes":
        text = str(value)
        return bytes.fromhex(text[2:] if text.startswith("0x") else text)
    raise SignerError(f"hash_typed_data 暂不支持 ABI 类型：{abi_type}")


def hash_typed_data(typed_data: dict[str, Any]) -> str:
    """按 EIP-712 计算 0x1901 ‖ domainSeparator ‖ structHash 的 keccak256。

    支持我们的 Order 类型（uint/address/bytes32 字段），同时输出标准 typed-data 结构，
    可直接通过官方测试向量校验。
    """
    types = typed_data.get("types", {})
    primary = typed_data.get("primaryType", "Order")
    domain = typed_data.get("domain", {})
    message = typed_data.get("message", {})
    if primary not in types:
        raise SignerError(f"typed_data 缺少 {primary} 类型定义")
    def _encode(type_name: str, values_fields: list[tuple[str, str]], values_source: dict[str, Any]) -> bytes:
        # EIP-712：string 在编码前先取 keccak256，编码时按 bytes32 处理
        type_hash = keccak(text=_type_string(type_name, values_fields))
        abi_types: list[str] = ["bytes32"]
        abi_values: list[Any] = [type_hash]
        for name, abi_type in values_fields:
            abi_types.append("bytes32" if abi_type == "string" else abi_type)
            abi_values.append(_eip712_value(abi_type, values_source[name]))
        return abi_encode(abi_types, abi_values)

    domain_fields = [(f["name"], f["type"]) for f in types.get("EIP712Domain", [{"name": n, "type": t} for n, t in DOMAIN_FIELDS])]
    order_fields = [(f["name"], f["type"]) for f in types[primary]]
    domain_separator = keccak(_encode("EIP712Domain", domain_fields, domain))
    struct_hash = keccak(_encode(primary, order_fields, message))
    return _hex0x(keccak(b"\x19\x01" + domain_separator + struct_hash))


def contract_for(protocol: Protocol, chain_id: int, is_neg_risk: bool = False, is_yield_bearing: bool = False) -> str:
    if protocol == "PREDICT":
        try:
            return PREDICT_EXCHANGE_BY_CHAIN[chain_id]
        except KeyError as exc:
            raise SignerError(f"PREDICT 协议不支持 chain_id={chain_id}") from exc
    if protocol == "LEGACY":
        try:
            return LEGACY_EXCHANGE_BY_CHAIN[chain_id][(bool(is_neg_risk), bool(is_yield_bearing))]
        except KeyError as exc:
            raise SignerError(f"LEGACY 协议不支持 chain_id={chain_id} / negRisk={is_neg_risk} / yieldBearing={is_yield_bearing}") from exc
    raise SignerError(f"未知协议：{protocol}")


def build_order_typed_data(
    protocol: Protocol,
    *,
    chain_id: int = 56,
    maker: str,
    token_or_position_id: str,
    maker_amount: int,
    taker_amount: int,
    side: int,
    salt: int,
    expiration: int,
    fee_rate_bps: int = 0,
    nonce: int = 0,
    signature_type: int = 0,
    builder: str = ZERO_HASH,
    is_neg_risk: bool = False,
    is_yield_bearing: bool = False,
    taker: str = ZERO_ADDRESS,
) -> dict[str, Any]:
    """构造标准 EIP-712 typed data（可直接交给任意钱包 / SDK 的 signTypedData）。"""
    if side not in (0, 1):
        raise SignerError("side 只能是 0(BUY) 或 1(SELL)")
    if protocol == "LEGACY":
        domain = {
            "name": PROTOCOL_NAME_LEGACY,
            "version": PROTOCOL_VERSION,
            "chainId": int(chain_id),
            "verifyingContract": contract_for("LEGACY", chain_id, is_neg_risk, is_yield_bearing),
        }
        fields = LEGACY_ORDER_TYPES
        message: dict[str, Any] = {
            "salt": str(salt),
            "maker": maker,
            "signer": maker,
            "taker": taker,
            "tokenId": str(token_or_position_id),
            "makerAmount": str(maker_amount),
            "takerAmount": str(taker_amount),
            "expiration": str(expiration),
            "nonce": str(nonce),
            "feeRateBps": str(fee_rate_bps),
            "side": int(side),
            "signatureType": int(signature_type),
        }
    elif protocol == "PREDICT":
        domain = {
            "name": PROTOCOL_NAME_PREDICT,
            "version": PROTOCOL_VERSION,
            "chainId": int(chain_id),
            "verifyingContract": contract_for("PREDICT", chain_id),
        }
        fields = PREDICT_ORDER_TYPES
        message = {
            "salt": str(salt),
            "maker": maker,
            "positionId": str(token_or_position_id),
            "makerAmount": str(maker_amount),
            "takerAmount": str(taker_amount),
            "side": int(side),
            "expiration": int(expiration),
            "builder": builder,
        }
    else:
        raise SignerError(f"未知协议：{protocol}")
    return {
        "types": {
            "EIP712Domain": [{"name": n, "type": t} for n, t in DOMAIN_FIELDS],
            "Order": [{"name": n, "type": t} for n, t in fields],
        },
        "primaryType": "Order",
        "domain": domain,
        "message": message,
    }


def _jwt_expiry(token: str) -> float | None:
    try:
        payload_part = token.split(".")[1]
        padded = payload_part + "=" * (-len(payload_part) % 4)
        payload = json.loads(base64.urlsafe_b64decode(padded.encode("ascii")))
        exp = payload.get("exp")
        return float(exp) if exp is not None else None
    except Exception:
        return None


class AuthSigner:
    def __init__(self, settings: Settings, client: Any | None = None, clock=time.time) -> None:
        self.settings = settings
        self.client = client
        self._clock = clock
        self.dry_run = settings.dry_run
        self._account: Any | None = None
        self._jwt: str | None = None
        self._jwt_exp: float = 0.0
        self._jwt_lock = asyncio.Lock()
        self._refresh_task: asyncio.Task[Any] | None = None
        self._refresh_stop = asyncio.Event()
        self.auth_error: str | None = None
        self.last_auth_at: float | None = None

        if not self.dry_run:
            if not settings.has_usable_private_key():
                raise SignerNotConfigured("实盘模式缺少可用的 PREDICT_PRIVATE_KEY（仅从 .env 读取）")
            try:
                self._account = Account.from_key(settings.private_key)
            except Exception as exc:  # 不把私钥内容带入异常
                raise SignerNotConfigured(f"PREDICT_PRIVATE_KEY 格式无效：{type(exc).__name__}") from exc
            derived = to_checksum_address(self._account.address)
            configured = (settings.wallet_address or "").strip()
            if configured:
                if not re.fullmatch(r"0x[0-9a-fA-F]{40}", configured):
                    raise SignerNotConfigured("PREDICT_WALLET_ADDRESS 格式无效（应为 0x + 40 位十六进制地址）")
                if to_checksum_address(configured).lower() != derived.lower():
                    # 不把两个地址或私钥带入异常信息
                    raise SignerNotConfigured("PREDICT_WALLET_ADDRESS 与 PREDICT_PRIVATE_KEY 推导出的钱包地址不一致")
            self.maker_address = derived
        else:
            address = settings.wallet_address
            if address and re.fullmatch(r"0x[0-9a-fA-F]{40}", address):
                self.maker_address = to_checksum_address(address)
            else:
                self.maker_address = to_checksum_address(PAPER_MAKER_ADDRESS)

    # ------------------------------------------------------------------ 身份 / JWT
    @property
    def signer_address(self) -> str:
        return self.maker_address

    def attach_client(self, client: Any) -> None:
        self.client = client

    @property
    def jwt(self) -> str | None:
        return self._jwt

    @property
    def jwt_expires_at(self) -> float | None:
        return self._jwt_exp or None

    def invalidate_jwt(self) -> None:
        self._jwt = None
        self._jwt_exp = 0.0

    def _token_is_fresh(self, margin_seconds: float = 300.0) -> bool:
        return bool(self._jwt) and self._clock() < (self._jwt_exp - margin_seconds)

    async def authenticate(self, *, force: bool = False) -> str | None:
        """DRY_RUN 直接跳过；实盘完成 GET /v1/auth/message -> 签名 -> POST /v1/auth。"""
        if self.dry_run:
            self.auth_error = None
            return None
        if self.client is None:
            raise SignerNotConfigured("未绑定 PredictClient，无法完成登录")
        if self._account is None:
            raise SignerNotConfigured("实盘模式未加载签名账户")
        async with self._jwt_lock:
            if not force and self._token_is_fresh():
                return self._jwt
            try:
                message_resp = await self.client.get_auth_message()
                message = (message_resp.get("data") or {}).get("message")
                if not isinstance(message, str) or not message:
                    raise SignerError("GET /v1/auth/message 未返回 data.message")
                signed = Account.sign_message(encode_defunct(text=message), private_key=self._account.key)
                signature = _hex0x(signed.signature)
                auth_resp = await self.client.post_auth(
                    {"signer": self._account.address, "message": message, "signature": signature}
                )
                data = auth_resp.get("data") or {}
                token = data.get("token")
                if not isinstance(token, str) or not token:
                    raise SignerError("POST /v1/auth 未返回 data.token")
                exp = _jwt_expiry(token)
                if exp is None:
                    raw_exp = data.get("expiresAt")
                    if isinstance(raw_exp, (int, float)):
                        exp = float(raw_exp) / (1000.0 if raw_exp > 10_000_000_000 else 1.0)
                    elif isinstance(raw_exp, str):
                        try:
                            from datetime import datetime

                            exp = datetime.fromisoformat(raw_exp.replace("Z", "+00:00")).timestamp()
                        except ValueError:
                            exp = None
                    if exp is None:
                        exp = self._clock() + 24 * 3600.0
                self._jwt = token
                self._jwt_exp = float(exp)
                self.last_auth_at = self._clock()
                self.auth_error = None
                logger.info("Predict JWT 登录成功，到期时间 %.0f", self._jwt_exp)
                return self._jwt
            except Exception as exc:
                self.auth_error = f"{type(exc).__name__}: {exc}"
                logger.warning("Predict JWT 登录失败：%s", self.auth_error)
                raise

    async def get_jwt(self, *, force_refresh: bool = False) -> str | None:
        if self.dry_run:
            return None
        if not force_refresh and self._token_is_fresh():
            assert self._jwt is not None
            return self._jwt
        return await self.authenticate(force=True)

    def start_refresh_loop(self) -> asyncio.Task[Any] | None:
        """实盘启动后台 JWT 定时刷新任务；DRY_RUN 不启动。"""
        if self.dry_run:
            return None
        if self._refresh_task is None or self._refresh_task.done():
            self._refresh_stop.clear()
            self._refresh_task = asyncio.create_task(self._refresh_loop(), name="predict-jwt-refresh")
        return self._refresh_task

    async def stop_refresh_loop(self) -> None:
        self._refresh_stop.set()
        task = self._refresh_task
        self._refresh_task = None
        if task is not None and not task.done():
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass

    async def _refresh_loop(self) -> None:
        backoff = 5.0
        while not self._refresh_stop.is_set():
            delay = 30.0
            try:
                await self.get_jwt()
                delay = max(15.0, min(3600.0, self._jwt_exp - self._clock() - 300.0))
                backoff = 5.0
            except asyncio.CancelledError:
                raise
            except Exception:
                delay = backoff
                backoff = min(300.0, backoff * 2.0)
            try:
                await asyncio.wait_for(self._refresh_stop.wait(), timeout=delay)
                break
            except asyncio.TimeoutError:
                continue

    def auth_status(self) -> dict[str, Any]:
        if self.dry_run:
            return {
                "mode": "DRY_RUN",
                "authenticated": False,
                "skipped": True,
                "signer": self.maker_address,
                "jwt_expires_at": None,
                "message": "影子盘：跳过真实私钥签名、JWT 登录与真实发单",
                "error": None,
            }
        return {
            "mode": "LIVE",
            "authenticated": self._token_is_fresh(0.0),
            "skipped": False,
            "signer": self.maker_address,
            "jwt_expires_at": self._jwt_exp or None,
            "message": "JWT 有效" if self._token_is_fresh(0.0) else "等待登录",
            "error": self.auth_error,
        }

    # ------------------------------------------------------------------ 订单构造 / 签名
    def sign_typed_data_hash(self, typed_data: dict[str, Any]) -> tuple[str, str]:
        """实盘：对 EIP-712 digest 做 secp256k1 签名并返回 (order_hash, signature)。"""
        if self.dry_run:
            raise SignerNotConfigured("DRY_RUN 模式禁止真实私钥签名")
        if self._account is None:
            raise SignerNotConfigured("实盘模式未加载签名账户")
        order_hash = hash_typed_data(typed_data)
        signed = Account.unsafe_sign_hash(bytes.fromhex(order_hash[2:]), private_key=self._account.key)
        return order_hash, _hex0x(signed.signature)

    def build_limit_order(
        self,
        *,
        market: Market,
        outcome: str,
        side: Literal["BUY", "SELL"],
        price: float,
        qty: float,
        purpose: str,
        is_post_only: bool,
        local_order_id: str | None = None,
        now_ts: float | None = None,
        salt: int | None = None,
        allow_taker_entry: bool = False,
    ) -> OrderRequest:
        """构造 LIMIT(GTD) 订单并签名；DRY_RUN 下仅生成确定性占位签名。

        金额使用 18 位精度整数 wei：
        - BUY : makerAmount = 支付 USDT，takerAmount = 获得份数
        - SELL: makerAmount = 卖出份数，takerAmount = 获得 USDT
        """
        if outcome not in ("YES", "NO"):
            raise SignerError("outcome 必须是 YES 或 NO")
        if side not in ("BUY", "SELL"):
            raise SignerError("side 必须是 BUY 或 SELL")
        if market.protocol not in ("LEGACY", "PREDICT"):
            raise SignerError(f"不支持的协议：{market.protocol}")
        now = float(now_ts if now_ts is not None else self._clock())
        precision = max(0, min(int(market.decimal_precision), 6))
        tick = Decimal(1).scaleb(-precision)
        price_d = Decimal(str(price)).quantize(tick, rounding=ROUND_DOWN)
        qty_d = Decimal(str(qty)).quantize(SHARE_STEP, rounding=ROUND_DOWN)
        if price_d <= 0 or price_d >= 1:
            raise SignerError(f"限价必须在 (0,1) 内：{price}")
        if qty_d < SHARE_STEP:
            raise SignerError(f"下单份数过小（最小 0.01）：{qty}")
        if purpose == "ENTRY" and side == "BUY" and not is_post_only and not allow_taker_entry:
            raise SignerError("入场买单必须开启 isPostOnly=True（Maker 限价保护）")

        price_wei = int(price_d * WEI)
        qty_wei = int(qty_d * WEI)
        if side == "BUY":
            maker_amount = price_wei * qty_wei // WEI
            taker_amount = qty_wei
        else:
            maker_amount = qty_wei
            taker_amount = price_wei * qty_wei // WEI
        if maker_amount <= 0 or taker_amount <= 0:
            raise SignerError("订单金额计算为零，拒绝构造")

        local_id = local_order_id or f"ord_{uuid.uuid4().hex[:16]}"
        salt_value = int(salt) if salt is not None else secrets.randbits(63)
        token_id = market.token_id(outcome) or "1"
        if market.protocol == "PREDICT":
            expiration = int(now) + PREDICT_EXPIRATION_SECONDS
        else:
            expiration = LEGACY_NO_EXPIRATION
        typed_data = build_order_typed_data(
            market.protocol,
            chain_id=self.settings.chain_id,
            maker=self.maker_address,
            token_or_position_id=token_id,
            maker_amount=maker_amount,
            taker_amount=taker_amount,
            side=0 if side == "BUY" else 1,
            salt=salt_value,
            expiration=expiration,
            fee_rate_bps=int(market.fee_rate_bps),
            nonce=0,
            signature_type=0,
            is_neg_risk=market.is_neg_risk,
            is_yield_bearing=market.is_yield_bearing,
        )
        if self.dry_run:
            order_hash = hash_typed_data(typed_data)
            # 占位签名：65 字节全 0；不读取私钥，不调用签名接口
            signature = "0x" + "00" * 65
        else:
            order_hash, signature = self.sign_typed_data_hash(typed_data)

        if market.protocol == "PREDICT":
            order_body: dict[str, Any] = {
                "salt": str(salt_value),
                "maker": self.maker_address,
                "positionId": str(token_id),
                "makerAmount": str(maker_amount),
                "takerAmount": str(taker_amount),
                "side": 0 if side == "BUY" else 1,
                "expiration": expiration,
                "builder": None,  # 签名时 builder 为 32 字节 0；请求体按官方文档置 null
                "signature": signature,
                "hash": order_hash,
            }
            request_body: dict[str, Any] = {
                "order": order_body,
                "price": str(price_wei),
                "timeInForce": "GTD",
                "isPostOnly": bool(is_post_only),
                "selfTradePrevention": "CANCEL_MAKER",
            }
            exchange_path = "/v2/orders"
        else:
            order_body = {
                "hash": order_hash,
                "salt": str(salt_value),
                "maker": self.maker_address,
                "signer": self.maker_address,
                "taker": ZERO_ADDRESS,
                "tokenId": str(token_id),
                "makerAmount": str(maker_amount),
                "takerAmount": str(taker_amount),
                "expiration": str(expiration),
                "nonce": "0",
                "feeRateBps": str(int(market.fee_rate_bps)),
                "side": 0 if side == "BUY" else 1,
                "signatureType": 0,
                "signature": signature,
            }
            request_body = {
                "data": {
                    "order": order_body,
                    "pricePerShare": str(price_wei),
                    "strategy": "LIMIT",
                    "isPostOnly": bool(is_post_only),
                    "selfTradePrevention": "CANCEL_MAKER",
                }
            }
            exchange_path = "/v1/orders"

        return OrderRequest(
            local_order_id=local_id,
            market_id=market.market_id,
            protocol=market.protocol,
            outcome=outcome,  # type: ignore[arg-type]
            side=side,
            purpose=purpose,
            price=float(price_d),
            qty=float(qty_d),
            notional_usdt=round(float(price_d * qty_d), 8),
            is_post_only=bool(is_post_only),
            exchange_path=exchange_path,
            request_body=request_body,
            order_hash=order_hash,
            signature=signature,
            expiration=expiration,
            simulated=self.dry_run,
            created_at=now,
            typed_data=typed_data,
        )

    def paper_order_hash(self, *parts: Any) -> str:
        """辅助：为本地模拟动作生成不可混淆的哈希（不用于真实下单）。"""
        return "0x" + hashlib.sha256(":".join(map(str, parts)).encode("utf-8")).hexdigest()
