# J1939 Parquet Dashboard

Streamlit prototype om J1939/CAN-signalen uit Parquet-bestanden te visualiseren.

Deze versie gebruikt een **globale signaalselectie**:

1. Kies eerst je Azure Blob-container of lokale Parquet-map.
2. Kies optioneel een device/applicatie-map in de container.
3. De app laadt standaard alle Parquet-bestanden onder die selectie.
4. De signaallijst bevat signalen uit alle berichten/logbestanden.
5. Je kiest per grafiek welke signalen je wil plotten.

## Lokaal starten op Windows PowerShell

Ga naar de map waar `app.py` en `requirements.txt` staan:

```powershell
cd C:\Users\User\Downloads\j1939_streamlit_dashboard_all_signals\j1939_streamlit_dashboard
```

Maak een virtuele omgeving en installeer dependencies:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Start de app:

```powershell
.\.venv\Scripts\python.exe -m streamlit run app.py --server.port 8504
```

Open daarna:

```text
http://localhost:8504
```

## Azure instellingen

Je kunt werken met een Azure container-URL of met een connection string.

### Optie A: container-URL

Voor een publieke container of SAS-URL:

```text
Azure container-URL:
https://storagekdgcss.blob.core.windows.net/cssinputcontainer1-parquet
```

Als de container private is, moet de URL een SAS-token bevatten.

### Optie B: connection string

Gebruik dan:

```text
Azure Storage connection string:
DefaultEndpointsProtocol=https;AccountName=storagekdgcss;AccountKey=...;EndpointSuffix=core.windows.net

Containernaam bij connection string:
cssinputcontainer1-parquet

Basis-prefix:
```

Laat `Basis-prefix` leeg om vanaf de root van de container te zoeken.

## Device/applicatie-selectie

Als je container bijvoorbeeld dit bevat:

```text
device_A/log1.parquet
device_A/log2.parquet
device_B/log1.parquet
```

Dan toont de app een dropdown:

```text
Device / applicatie
- Alle devices / applicaties
- device_A
- device_B
```

Kies een device/applicatie. De app gebruikt daarna alle `.parquet`-bestanden onder die map om de globale signaallijst te bouwen.

## Performance

Standaard gebruikt de app alle Parquet-bestanden onder de gekozen device/applicatie. Dat is correct voor volledige signaaldetectie, maar kan traag zijn bij heel veel grote bestanden.

In de sidebar staat daarom onder **Performance-instellingen**:

```text
Max Parquet-bestanden laden (0 = alle)
```

Laat deze op `0` voor volledige data. Zet tijdelijk lager om snel te testen.

## Visualisatie

De app ondersteunt:

- long/tidy data: `timestamp`, `signal_name`, `value`, eventueel `unit`, `pgn`, `spn`
- wide data: `timestamp` + numerieke signaalkolommen
- meerdere grafieken
- per grafiek eigen signaalselectie
- tijdsfilter
- voertuig/rit-filter indien zulke kolommen bestaan
- aggregatie: raw, 1 second, 10 seconds, 1 minute, 5 minutes
- CSV-export van de selectie
