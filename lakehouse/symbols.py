"""The demo symbol catalog. Mirrored by Symbols in services/internal/tick/tick.go."""

SECTORS = {
    "tech": ["AAPL", "MSFT", "GOOG", "NVDA", "META"],
    "banks": ["JPM", "BAC", "GS", "MS", "WFC"],
    "energy": ["XOM", "CVX", "COP", "SLB", "EOG"],
    "health": ["JNJ", "PFE", "UNH", "MRK", "ABBV"],
    "consumer": ["AMZN", "TSLA", "HD", "NKE", "MCD"],
}
SECTOR_OF = {symbol: sector for sector, symbols in SECTORS.items() for symbol in symbols}
