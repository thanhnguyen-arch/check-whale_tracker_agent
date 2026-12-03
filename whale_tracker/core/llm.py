"""LLM wrapper for generating signal interpretations"""
import asyncio
import logging
from typing import Dict

from openai import AsyncOpenAI

from whale_tracker.core import config

logger = logging.getLogger(__name__)


class SignalInterpreter:
    def __init__(self):
        if not config.OPENAI_API_KEY:
            logger.warning("OPENAI_API_KEY not set - all LLM calls will use template fallback")
            self.client = None
        else:
            self.client = AsyncOpenAI(api_key=config.OPENAI_API_KEY)

        self.model = config.LLM_MODEL
        self.timeout = config.LLM_TIMEOUT

    async def interpret_signal(self, signal_data: Dict) -> str:
        """
        Interpret a whale signal using LLM.

        Args:
            signal_data: Dict with keys like:
                - wallet_address: str
                - wallet_label: str
                - buy_count_7d: int
                - sell_count_7d: int
                - avg_holding_time: str
                - win_rate: float
                - token_name: str
                - trade_type: str (swap/deposit/withdraw)
                - amount_usd: float
                - timestamp: str

        Returns:
            str: Short interpretation message (or template if timeout/no API key)
        """
        if not self.client:
            return self._get_template_response(signal_data)

        try:
            prompt = self._build_prompt(signal_data)

            response = await asyncio.wait_for(
                self._call_openai(prompt),
                timeout=self.timeout
            )

            return response.strip()

        except asyncio.TimeoutError:
            logger.warning(f"LLM timeout for signal {signal_data.get('wallet_address', 'unknown')}")
            return self._get_template_response(signal_data)

        except Exception as e:
            logger.warning(f"LLM error: {e}")
            return self._get_template_response(signal_data)

    async def _call_openai(self, prompt: str) -> str:
        """Call OpenAI API with current client"""
        if not self.client:
            raise ValueError("OpenAI client not initialized")

        response = await self.client.chat.completions.create(
            model=self.model,
            messages=[
                {
                    "role": "system",
                    "content": "You are a crypto trading analyst. Provide brief, actionable insights about whale trading activity. Keep response under 100 words. Use only the provided data, no price predictions, no buy/sell advice."
                },
                {
                    "role": "user",
                    "content": prompt
                }
            ],
            temperature=0.7,
            max_tokens=100,
        )

        return response.choices[0].message.content

    def _build_prompt(self, signal_data: Dict) -> str:
        """Build prompt for LLM"""
        wallet = signal_data.get("wallet_address", "unknown")
        token = signal_data.get("token_name", "unknown")
        amount = signal_data.get("amount_usd", 0)
        trade_type = signal_data.get("trade_type", "unknown")
        buy_count = signal_data.get("buy_count_7d", 0)
        sell_count = signal_data.get("sell_count_7d", 0)
        win_rate = signal_data.get("win_rate", 0)

        prompt = f"""Analyze this whale trading signal:

Wallet: {wallet[:10]}...{wallet[-4:]}
Token: {token}
Trade Type: {trade_type}
Amount: ${amount:,.0f}
7-Day Activity: {buy_count} buys, {sell_count} sells
Win Rate: {win_rate:.1%}

Provide a brief insight about this activity and what it might indicate. Use ONLY the data provided."""
        return prompt

    def _get_template_response(self, signal_data: Dict) -> str:
        """Fallback template response when LLM fails"""
        trade_type = signal_data.get("trade_type", "unknown")
        token = signal_data.get("token_name", "unknown")
        amount = signal_data.get("amount_usd", 0)

        emoji = {
            "swap": "🔄",
            "deposit": "📥",
            "withdraw": "📤",
            "bridge": "🌉"
        }.get(trade_type, "📊")

        return f"{emoji} Whale {trade_type} ${amount:,.0f} of {token}"


interpreter = SignalInterpreter()


async def interpret_signal(signal_data: Dict) -> str:
    """Public function to interpret a signal"""
    return await interpreter.interpret_signal(signal_data)
