#!/usr/bin/env python3
"""
Predict.fun LEGACY 协议授权检查与配置脚本
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

try:
    from web3 import Web3
    from web3.exceptions import (
        BlockNotFound,
        ContractLogicError,
        TimeExhausted,
        TransactionNotFound,
    )
    from web3.middleware import ExtraDataToPOAMiddleware as _poa
except ImportError:
    print("需要安装 web3: pip install web3")
    sys.exit(1)


# ------------------------------------------------------------------ RPC 管理器
class RPCManager:
    """管理多个 BSC RPC，在请求失败时自动切换。"""

    def __init__(self, rpc_urls: List[str], timeout: float = 10.0, retry_delay: float = 2.0) -> None:
        self.rpc_urls: List[str] = rpc_urls
        self.timeout: float = timeout
        self.retry_delay: float = retry_delay
        self.current_idx: int = 0
        # web3.py v7: 使用 request_kwargs={"timeout": ...} 而非 deprecated timeout_timeout
        self.w3s: List[Web3] = [
            Web3(Web3.HTTPProvider(url, request_kwargs={"timeout": self.timeout})) for url in rpc_urls
        ]
        # 安全注入 POA 中间件（web3.py v7 兼容方式）
        try:
            for w3 in self.w3s:
                w3.middleware_onion.inject(_poa, layer=0)
        except NameError:
            # geth_poa_middleware 在某些环境中可能未直接导入，静默忽略
            pass
        except Exception:
            # 其他任意错误（如已注入）均不中断启动
            pass

    def _next_w3(self) -> Web3:
        self.current_idx = (self.current_idx + 1) % len(self.w3s)
        return self.w3s[self.current_idx]

    def call(self, method: str, params: List[Any] | None = None, max_retries: int = 3) -> Any:
        """调用 JSON-RPC 方法，在失败时自动切换 RPC。"""
        for attempt in range(max_retries):
            w3 = self._next_w3()
            try:
                if method == "eth_getLogs":
                    # eth_getLogs 在大范围查询上成本高昂，优先使用更轻量的方法
                    raise RuntimeError("eth_getLogs 已禁用，请使用更轻量的方法")
                result = w3.manager.request_blocking(method, params or [])
                return result
            except Exception as exc:
                # 最后一次尝试仍然失败，重新抛出
                if attempt == max_retries - 1:
                    raise
                # 短暂暂停后切换 RPC
                time.sleep(self.retry_delay)
        raise RuntimeError("All RPCs failed")


# ------------------------------------------------------------------ 常量
# BSC Mainnet (56) 的官方部署地址
# USDT 是 ERC-20
USDT_ADDRESS = Web3.to_checksum_address("0x55d398326f99059fF775485246999027B3197955")
# 非生息 LEGACY ConditionalTokens (ERC-1155)
CONDITIONALTOKENS_ADDRESS = Web3.to_checksum_address("0x22DA1810B194ca018378464a58f6Ac2B10C9d244")
# LEGACY 交换合约
LEGACY_EXCHANGE_ADDRESS = Web3.to_checksum_address("0x8BC070BEdAB741406F4B1Eb65A72bee27894B689")

# ERC-20 ABI 用于 USDT 余额查询（仅作 reference，本脚本主要检查 ERC-1155）
ERC20_ABI = json.loads(
    '[{"constant": true, "inputs": [{"name": "owner", "type": "address"}], "outputs": [{"name": "balance", "type": "uint256"}], "name": "balanceOf"}]'
)

# ERC-1155 ABI 用于 isApprovedForAll 检查
ERC1155_ABI = [
    {
        "type": "function",
        "name": "isApprovedForAll",
        "inputs": [
            {"type": "address", "name": "owner"},
            {"type": "address", "name": "operator"}
        ],
        "outputs": [{"type": "bool"}],
        "stateMutability": "view"
    }
]

# RPC 列表（按顺序轮询）
RPC_URLS = [
    "https://bsc-dataseed.binance.org/",
    "https://bsc-dataseed1.binance.org/",
    "https://bsc-dataseed2.binance.org/",
]


# ------------------------------------------------------------------ ERC-1155 helpers
def erc1155_is_approved_for_all(w3: Web3, spender: str, owner: str) -> dict:
    """检查 ERC-1155 `isApprovedForAll(owner, spender)`。

    返回结构化结果：
    - AUTHORIZED：approved=True
    - NOT_AUTHORIZED：approved=False
    - CHECK_FAILED：approved=None
    
    地址验证顺序：
    1. 首先用 Web3.is_address() 验证地址格式（在 checksum 转换前）
    2. 然后用 Web3.to_checksum_address() 进行 checksum 地址转换
    3. 查询 ERC-1155 ConditionalTokens 合约
    
    不要在 USDT (ERC-20) 合约上查询，会导致结果错误。
    """
    # 1. 首先验证地址格式（在 checksum 转换前）
    if not w3.is_address(spender):
        return {
            "status": "CHECK_FAILED",
            "approved": None,
            "error": "Invalid spender address"
        }
    if not w3.is_address(owner):
        return {
            "status": "CHECK_FAILED",
            "approved": None,
            "error": "Invalid owner address"
        }
    # 2. 然后进行 checksum 转换
    spender = Web3.to_checksum_address(spender)
    owner = Web3.to_checksum_address(owner)
    
    # 3. 使用 ERC-1155 原生接口查询授权状态
    try:
        contract = w3.eth.contract(address=CONDITIONALTOKENS_ADDRESS, abi=ERC1155_ABI)
        result = contract.functions.isApprovedForAll(owner, spender).call()
        if result:
            return {
                "status": "AUTHORIZED",
                "approved": True
            }
        else:
            return {
                "status": "NOT_AUTHORIZED",
                "approved": False
            }
    except Exception as e:
        return {
            "status": "CHECK_FAILED",
            "approved": None,
            "error": f"{type(e).__name__}: {str(e)}"
        }


# ------------------------------------------------------------------ 主要验证流程
def check_wallet_approval(
    wallet_address: str,
    legacy_exchange_addresses: Dict[int, str],
    rpc_urls: List[str],
    check_only: bool = True,
) -> Dict[int, dict]:
    """检查钱包在所有链上对 LEGACY 交易所的 isApprovedForAll 状态。

    返回: {chain_id: result_dict}
     result_dict 结构：
    - AUTHORIZED：approved=True
    - NOT_AUTHORIZED：approved=False
    - CHECK_FAILED：approved=None
    """
    # 标准化地址格式
    wallet_address = Web3.to_checksum_address(wallet_address)

    results: Dict[int, dict] = {}
    rpc_mgr = RPCManager(rpc_urls)

    for chain_id, exchange_address in legacy_exchange_addresses.items():
        try:
            # 标准化交换合约地址
            exchange_address = Web3.to_checksum_address(exchange_address)

            # 使用轻量级方法检查授权状态
            # 在 ERC-1155 ConditionalTokens 合约上查询 isApprovedForAll
            # 不要在 USDT (ERC-20) 合约上查询，会导致结果错误

            w3 = rpc_mgr._next_w3()

            # 检查 ERC-1155 ConditionalTokens 是否已获批准
            # 查询: isApprovedForAll(wallet, exchange_operator)
            result = erc1155_is_approved_for_all(w3, exchange_address, wallet_address)
            results[chain_id] = result

        except Exception as exc:
            print(f"链 {chain_id} 授权检查系统错误: {exc}")
            results[chain_id] = {
                "status": "CHECK_FAILED",
                "approved": None,
                "error": f"SystemError: {str(exc)}"
            }

    return results


# ------------------------------------------------------------------ CLI 入口
def main() -> None:
    parser = argparse.ArgumentParser(
        description="Predict.fun LEGACY 协议授权检查与配置"
    )
    parser.add_argument(
        "--wallet",
        required=True,
        help="钱包地址 (0x...)",
    )
    parser.add_argument(
        "--rpc",
        default=RPC_URLS[0],
        help="BSC RPC 端点 (可多个用逗号分隔)",
    )
    parser.add_argument(
        "--rpc-list",
        default=",".join(RPC_URLS),
        help="多个 RPC 端点用逗号分隔 (覆盖 --rpc)",
    )
    parser.add_argument(
        "--check-only",
        action="store_true",
        help="仅检查授权状态，不执行 setApprovalForAll",
    )
    parser.add_argument(
        "--operator",
        default=LEGACY_EXCHANGE_ADDRESS,
        help="操作员合约地址 (默认: LEGACY exchange on BSC 56)",
    )
    parser.add_argument(
        "--operator-name",
        default="LEGACY_EXCHANGE",
        help="操作员名称 (用于日志)",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="详细输出",
    )

    args = parser.parse_args()

    # 处理 RPC 列表
    rpc_urls: List[str] = []
    if args.rpc_list:
        rpc_urls = [u.strip() for u in args.rpc_list.split(",") if u.strip()]
    elif args.rpc:
        rpc_urls = [args.rpc]

    if not rpc_urls:
        print("错误: 必须提供至少一个 RPC 端点 (--rpc 或 --rpc-list)")
        sys.exit(1)

    wallet = args.wallet.lower()
    operator = args.operator.lower()
    operator_name = args.operator_name

    print(f"=== LEGACY 授权检查 ===")
    print(f"钱包: {wallet}")
    print(f"操作员: {operator} ({operator_name})")
    print(f"RPC: {rpc_urls}")
    print()

    # 获取目标交易所地址 (按链 ID)
    # BSC Mainnet (56) 的标准 LEGACY exchange
    legacy_exchange_by_chain: Dict[int, str] = {
        56: operator,
    }

    # 检查授权
    results = check_wallet_approval(wallet, legacy_exchange_by_chain, rpc_urls, check_only=args.check_only)

    print("=== 授权检查结果 ===")
    for chain_id, result in sorted(results.items()):
        status = result.get("status", "UNKNOWN")
        approved = result.get("approved")
        error = result.get("error", "")
        if status == "AUTHORIZED":
            print(f"链 ID {chain_id}: ✅ AUTHORIZED: True")
        elif status == "NOT_AUTHORIZED":
            print(f"链 ID {chain_id}: ❌ NOT_AUTHORIZED: False")
        elif status == "CHECK_FAILED":
            print(f"链 ID {chain_id}: ⚠️ CHECK_FAILED: {error}")
        else:
            print(f"链 ID {chain_id}: ??? {result}")
    
    print()

    # 如需执行 setApprovalForAll
    if not args.check_only:
        print(f"执行 setApprovalForAll: {operator_name} -> {wallet}")
        print("⚠️  注意: 实际的 setApprovalForAll 事务需要通过 web3.py 发送到 ERC-1155 合约")
        print("   示例 (需要真实私钥):")
        print(
            "  w3.eth.account.send_transaction({\n"
            "      'from': wallet,\n"
            "      'to': erc1155_contract_address,\n"
            "      'data': encode_function_data(abi=['function setApprovalForAll(address,bool)'],\n"
            "          args=[operator, True])\n"
            "  })"
        )

        # 根据结果判断是否继续
        all_authorized = True
        for chain_id, result in sorted(results.items()):
            if result.get("status") != "AUTHORIZED":
                all_authorized = False
                break
        
        if not all_authorized:
            print(
                "\n检测到未授权状态。建议在继续交易前执行 setApprovalForAll。"
            )
        else:
            print("所有检查通过，可以继续交易。")
    else:
        # 检查是否所有结果都是 AUTHORIZED
        all_authorized = True
        for chain_id, result in sorted(results.items()):
            if result.get("status") != "AUTHORIZED":
                all_authorized = False
                break
        
        if all_authorized:
            print("所有授权检查通过。")
        else:
            print("部分授权检查未通过。请在继续交易前解决上述问题。")


if __name__ == "__main__":
    main()