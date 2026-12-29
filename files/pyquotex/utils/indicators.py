"""Technical indicators.

Behaviour notes (safety/correctness fixes):
- Values are returned at full float precision. The previous 2-decimal
  rounding destroyed FX-scale series (e.g. EURUSD ~1.085 became 1.09)
  and fed rounded values back into EMA/MACD recursions.
- Non-finite (NaN/inf) or non-numeric input yields an empty result
  instead of a poisoned series that silently compares False forever.
- Flat series are neutral: RSI=50, Stochastic %K=50, ADX/DI=0
  (previously RSI flat=0, %K flat=100, ADX flat crashed and ADX on a
  trend exploded because DI percentages were re-smoothed as if they
  were raw directional movement).
- Ichimoku Senkou A aligns Tenkan/Kijun by their end timestamps, and
  Chikou is only produced when ``closes`` are supplied (it previously
  returned shifted *lows*). Callers that do not pass closes get
  ``chikou=[]`` rather than wrong data.
"""

import math
import statistics


def _clean(values) -> list[float] | None:
    """Return floats, or None if any value is non-numeric/non-finite."""
    try:
        out = [float(v) for v in values]
    except (TypeError, ValueError):
        return None
    if any(not math.isfinite(v) for v in out):
        return None
    return out


def _valid_period(period) -> bool:
    return isinstance(period, int) and not isinstance(period, bool) and period >= 1


class TechnicalIndicators:
    @staticmethod
    def calculate_sma(prices: list[float], period: int) -> list[float]:
        """Calcula la Media Móvil Simple (SMA)"""
        prices = _clean(prices)
        if prices is None or not _valid_period(period) or len(prices) < period:
            return []
        window = sum(prices[:period])
        out = [window / period]
        for i in range(period, len(prices)):
            window += prices[i] - prices[i - period]
            out.append(window / period)
        return out

    @staticmethod
    def calculate_ema(prices: list[float], period: int) -> list[float]:
        """Calcula la Media Móvil Exponencial (EMA)"""
        prices = _clean(prices)
        if prices is None or not _valid_period(period) or len(prices) < period:
            return []
        multiplier = 2 / (period + 1)
        ema_values = [sum(prices[:period]) / period]
        for price in prices[period:]:
            ema_values.append(
                price * multiplier + ema_values[-1] * (1 - multiplier)
            )
        return ema_values

    @staticmethod
    def calculate_rsi(prices: list[float], period: int = 14) -> list[float]:
        """Calcula el Índice de Fuerza Relativa (RSI)"""
        prices = _clean(prices)
        if prices is None or not _valid_period(period) or len(prices) < period + 1:
            return []
        deltas = [prices[i + 1] - prices[i] for i in range(len(prices) - 1)]
        gain = [d if d > 0 else 0.0 for d in deltas]
        loss = [-d if d < 0 else 0.0 for d in deltas]
        avg_gain = sum(gain[:period]) / period
        avg_loss = sum(loss[:period]) / period

        def _rsi(ag: float, al: float) -> float:
            if al == 0:
                return 50.0 if ag == 0 else 100.0
            if ag == 0:
                return 0.0
            return 100 - (100 / (1 + ag / al))

        rsi_values = [_rsi(avg_gain, avg_loss)]
        for i in range(period, len(deltas)):
            avg_gain = (avg_gain * (period - 1) + gain[i]) / period
            avg_loss = (avg_loss * (period - 1) + loss[i]) / period
            rsi_values.append(_rsi(avg_gain, avg_loss))
        return rsi_values

    @staticmethod
    def calculate_macd(
            prices: list[float], fast_period: int = 12, slow_period: int = 26, signal_period: int = 9
    ) -> dict[str, list[float] | dict[str, float | None]]:
        """Calcula el MACD (Moving Average Convergence Divergence)"""
        empty: dict = {"macd": [], "signal": [], "histogram": [],
                       "current": {"macd": None, "signal": None, "histogram": None}}
        prices = _clean(prices)
        if (prices is None or not all(map(_valid_period,
                                          (fast_period, slow_period, signal_period)))
                or fast_period >= slow_period or len(prices) < slow_period):
            return empty
        fast_ema = TechnicalIndicators.calculate_ema(prices, fast_period)
        slow_ema = TechnicalIndicators.calculate_ema(prices, slow_period)
        offset = len(fast_ema) - len(slow_ema)
        macd_line = [fast_ema[i + offset] - slow_ema[i]
                     for i in range(len(slow_ema))]
        signal_line = TechnicalIndicators.calculate_ema(macd_line, signal_period)
        h_offset = len(macd_line) - len(signal_line)
        histogram = [macd_line[i + h_offset] - signal_line[i]
                     for i in range(len(signal_line))]
        return {
            "macd": macd_line,
            "signal": signal_line,
            "histogram": histogram,
            "current": {
                "macd": macd_line[-1] if macd_line else None,
                "signal": signal_line[-1] if signal_line else None,
                "histogram": histogram[-1] if histogram else None,
            },
        }

    @staticmethod
    def calculate_bollinger_bands(
            prices: list[float], period: int = 20, num_std: float = 2
    ) -> dict[str, list[float] | dict[str, float | None]]:
        """Calcula las Bandas de Bollinger"""
        prices = _clean(prices)
        if (prices is None or not _valid_period(period) or period < 2
                or not isinstance(num_std, (int, float))
                or isinstance(num_std, bool)
                or not math.isfinite(num_std) or num_std < 0
                or len(prices) < period):
            return {"upper": [], "middle": [], "lower": [],
                    "current": {"upper": None, "middle": None, "lower": None}}
        sma = TechnicalIndicators.calculate_sma(prices, period)
        upper_band, lower_band = [], []
        for i, middle in enumerate(sma):
            std = statistics.pstdev(prices[i:i + period])
            upper_band.append(middle + std * num_std)
            lower_band.append(middle - std * num_std)
        return {
            "upper": upper_band,
            "middle": sma,
            "lower": lower_band,
            "current": {
                "upper": upper_band[-1] if upper_band else None,
                "middle": sma[-1] if sma else None,
                "lower": lower_band[-1] if lower_band else None,
            },
        }

    @staticmethod
    def calculate_stochastic(
            prices: list[float],
            highs: list[float],
            lows: list[float],
            k_period: int = 14,
            d_period: int = 3,
    ) -> dict[str, list[float] | dict[str, float | None]]:
        """Calcula el Oscilador Estocástico"""
        prices, highs, lows = _clean(prices), _clean(highs), _clean(lows)
        if (prices is None or highs is None or lows is None
                or not _valid_period(k_period) or not _valid_period(d_period)
                or not (len(prices) == len(highs) == len(lows))
                or len(prices) < k_period):
            return {"k": [], "d": [], "current": {"k": None, "d": None}}
        k_values = []
        for i in range(len(prices) - k_period + 1):
            window_high = max(highs[i:i + k_period])
            window_low = min(lows[i:i + k_period])
            if window_high == window_low:
                k = 50.0  # flat window is neutral, not overbought
            else:
                k = ((prices[i + k_period - 1] - window_low)
                     / (window_high - window_low)) * 100
                k = min(100.0, max(0.0, k))
            k_values.append(k)
        d_values = TechnicalIndicators.calculate_sma(k_values, d_period)
        return {
            "k": k_values,
            "d": d_values,
            "current": {
                "k": k_values[-1] if k_values else None,
                "d": d_values[-1] if d_values else None,
            },
        }

    @staticmethod
    def calculate_atr(
            highs: list[float], lows: list[float], closes: list[float], period: int = 14
    ) -> list[float]:
        """Calcula el Average True Range (ATR)

        Needs ``period + 1`` bars: the first ATR averages ``period``
        true ranges, each of which needs a previous close. Previously
        ``period`` bars produced a value averaged over only
        ``period - 1`` ranges while dividing by ``period``.
        """
        highs, lows, closes = _clean(highs), _clean(lows), _clean(closes)
        if (highs is None or lows is None or closes is None
                or not _valid_period(period)
                or not (len(highs) == len(lows) == len(closes))
                or len(highs) < period + 1):
            return []
        true_ranges = [
            max(highs[i] - lows[i],
                abs(highs[i] - closes[i - 1]),
                abs(lows[i] - closes[i - 1]))
            for i in range(1, len(highs))
        ]
        atr_values = [sum(true_ranges[:period]) / period]
        for i in range(period, len(true_ranges)):
            atr_values.append(
                (atr_values[-1] * (period - 1) + true_ranges[i]) / period)
        return atr_values

    @staticmethod
    def calculate_adx(
            highs: list[float], lows: list[float], closes: list[float], period: int = 14
    ) -> dict[str, list[float] | dict[str, float | None]]:
        """Calcula el Average Directional Index (ADX)

        Wilder smoothing is applied to raw TR/+DM/-DM sums; DI is
        derived from those smoothed sums each bar. ``adx`` is empty
        until ``period`` DX values exist (needs ``2*period`` bars);
        ``plus_di``/``minus_di`` are available earlier.
        """
        empty: dict = {"adx": [], "plus_di": [], "minus_di": [],
                       "current": {"adx": None, "plus_di": None, "minus_di": None}}
        highs, lows, closes = _clean(highs), _clean(lows), _clean(closes)
        if (highs is None or lows is None or closes is None
                or not _valid_period(period)
                or not (len(highs) == len(lows) == len(closes))
                or len(highs) < period + 1):
            return empty
        tr, plus_dm, minus_dm = [], [], []
        for i in range(1, len(highs)):
            tr.append(max(highs[i] - lows[i],
                          abs(highs[i] - closes[i - 1]),
                          abs(lows[i] - closes[i - 1])))
            up = highs[i] - highs[i - 1]
            down = lows[i - 1] - lows[i]
            plus_dm.append(up if up > down and up > 0 else 0.0)
            minus_dm.append(down if down > up and down > 0 else 0.0)

        # Wilder smoothed sums, seeded with the first `period` values.
        s_tr = sum(tr[:period])
        s_plus = sum(plus_dm[:period])
        s_minus = sum(minus_dm[:period])
        plus_di, minus_di, dx_values = [], [], []
        for i in range(period, len(tr) + 1):
            if i > period:
                s_tr = s_tr - s_tr / period + tr[i - 1]
                s_plus = s_plus - s_plus / period + plus_dm[i - 1]
                s_minus = s_minus - s_minus / period + minus_dm[i - 1]
            p_di = 100 * s_plus / s_tr if s_tr > 0 else 0.0
            m_di = 100 * s_minus / s_tr if s_tr > 0 else 0.0
            plus_di.append(p_di)
            minus_di.append(m_di)
            denom = p_di + m_di
            dx_values.append(abs(p_di - m_di) / denom * 100 if denom > 0 else 0.0)

        adx_values: list[float] = []
        if len(dx_values) >= period:
            adx_values = [sum(dx_values[:period]) / period]
            for dx in dx_values[period:]:
                adx_values.append(
                    (adx_values[-1] * (period - 1) + dx) / period)
        return {
            "adx": adx_values,
            "plus_di": plus_di,
            "minus_di": minus_di,
            "current": {
                "adx": adx_values[-1] if adx_values else None,
                "plus_di": plus_di[-1] if plus_di else None,
                "minus_di": minus_di[-1] if minus_di else None,
            },
        }

    @staticmethod
    def calculate_ichimoku(
            highs: list[float],
            lows: list[float],
            tenkan_period: int = 9,
            kijun_period: int = 26,
            senkou_b_period: int = 52,
            closes: list[float] | None = None,
    ) -> dict[str, list[float] | dict[str, float | None]]:
        """Calcula el Ichimoku Cloud

        ``closes`` is optional for backward compatibility; without it
        ``chikou`` is empty instead of the previously returned shifted
        lows. Senkou A[i] averages Tenkan and Kijun *ending at the
        same bar* (aligned with ``kijun``).
        """
        empty: dict = {"tenkan": [], "kijun": [], "senkou_a": [],
                       "senkou_b": [], "chikou": [],
                       "current": {"tenkan": None, "kijun": None,
                                   "senkou_a": None, "senkou_b": None,
                                   "chikou": None}}
        highs, lows = _clean(highs), _clean(lows)
        closes_clean = _clean(closes) if closes is not None else None
        if (highs is None or lows is None
                or (closes is not None and closes_clean is None)
                or not all(map(_valid_period,
                               (tenkan_period, kijun_period, senkou_b_period)))
                or len(highs) != len(lows)
                or (closes_clean is not None and len(closes_clean) != len(highs))
                or len(highs) < senkou_b_period):
            return empty

        def donchian(period: int) -> list[float]:
            return [
                (max(highs[i:i + period]) + min(lows[i:i + period])) / 2
                for i in range(len(highs) - period + 1)
            ]

        tenkan = donchian(tenkan_period)
        kijun = donchian(kijun_period)
        senkou_b = donchian(senkou_b_period)
        # kijun[j] ends at bar j+kijun_period-1; the tenkan ending at
        # the same bar is tenkan[j + kijun_period - tenkan_period].
        shift = kijun_period - tenkan_period
        senkou_a = [
            (tenkan[j + shift] + kijun[j]) / 2
            for j in range(len(kijun))
            if 0 <= j + shift < len(tenkan)
        ]
        chikou = closes_clean[kijun_period:] if closes_clean else []
        return {
            "tenkan": tenkan,
            "kijun": kijun,
            "senkou_a": senkou_a,
            "senkou_b": senkou_b,
            "chikou": chikou,
            "current": {
                "tenkan": tenkan[-1] if tenkan else None,
                "kijun": kijun[-1] if kijun else None,
                "senkou_a": senkou_a[-1] if senkou_a else None,
                "senkou_b": senkou_b[-1] if senkou_b else None,
                "chikou": chikou[-1] if chikou else None,
            },
        }
