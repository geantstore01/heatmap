# Binance Orderflow Heatmap

Application Python temps reel pour visualiser le carnet d'ordres Binance BTCUSDT dans un style Bookmap/ATAS.

## Fonctionnalites

- WebSocket Binance `depth@100ms` pour la liquidite passive.
- WebSocket Binance `aggTrade` pour les bulles de volume execute.
- WebSocket Binance `kline_1m` pour le prix et le volume.
- Heatmap filtree par percentiles pour faire ressortir les gros niveaux de liquidite.
- Bulles vertes/rouges pour achats et ventes agressifs.
- Profondeur BID/ASK a droite.
- Zoom temps/prix, suivi live, pause, reset.
- Filtres interactifs `Floor`, `Ceil`, `Power`, `Trades`.

## Installation

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

## Lancement

```powershell
.\run_heatmap.bat
```

Ou directement :

```powershell
.\.venv\Scripts\python.exe heatmap_binance_realtime.py
```

## Reglages utiles

- `Floor` : filtre le bruit de fond de la heatmap.
- `Ceil` : selectionne les niveaux de liquidite les plus forts.
- `Power` : compresse les volumes ordinaires.
- `Trades` : filtre les petites bulles de volume execute.

Reglage conseille pour commencer :

```text
Floor: 85-92
Ceil: 98-99
Power: 1.8-2.5
Trades: 40-70
```

## Notes

Ce projet est un outil de visualisation et d'analyse. Il ne place aucun ordre reel et ne constitue pas un conseil financier.
