# J1939 Parquet Dashboard

Streamlit prototype om J1939/CAN-signalen uit Parquet-bestanden te visualiseren.

Deze versie ondersteunt:

- keuze tussen meerdere Azure opslagaccounts/containers via **opslagprofielen**
- device/applicatie-selectie op basis van mappen in de container
- globale signaalselectie over alle Parquet-bestanden onder de gekozen device/applicatie
- meerdere grafieken, elk met eigen signaalselectie
- long/tidy en wide Parquet-layouts
- filters op tijd, voertuig en rit/sessie indien kolommen bestaan
- CSV-export

## Lokaal starten op Windows PowerShell

Ga naar de map waar `app.py` en `requirements.txt` staan:

```powershell
cd C:\Users\User\Downloads\j1939_streamlit_dashboard_multi_storage\j1939_streamlit_dashboard
```

Maak een virtuele omgeving en installeer dependencies:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Start de app:

```powershell
.\.venv\Scripts\python.exe -m streamlit run app.py --server.port 8506
```

Open daarna:

```text
http://localhost:8506
```

## Meerdere opslagaccounts/containers instellen

Zet credentials niet in GitHub. Gebruik lokaal `.streamlit/secrets.toml` en in Streamlit Community Cloud **App settings → Secrets**.

Voor één standaardprofiel kun je dit gebruiken:

```toml
[azure]
connection_string = "DefaultEndpointsProtocol=https;AccountName=storagekdgcss;AccountKey=...;EndpointSuffix=core.windows.net"
container_url = "https://storagekdgcss.blob.core.windows.net/cssinputcontainer1-parquet"
container = "cssinputcontainer1-parquet"
prefix = ""
```

Voor meerdere profielen gebruik je dit formaat:

```toml
[storage_accounts.kdg_css]
label = "KdG CSS - La Coruna logger"
connection_string = "DefaultEndpointsProtocol=https;AccountName=storagekdgcss;AccountKey=...;EndpointSuffix=core.windows.net"
container_url = "https://storagekdgcss.blob.core.windows.net/cssinputcontainer1-parquet"
container = "cssinputcontainer1-parquet"
prefix = ""

[storage_accounts.test_logger]
label = "Test logger account"
connection_string = "DefaultEndpointsProtocol=https;AccountName=<ander-account>;AccountKey=...;EndpointSuffix=core.windows.net"
container_url = "https://<ander-account>.blob.core.windows.net/<andere-container>"
container = "<andere-container>"
prefix = ""
```

In de app verschijnt daarna een dropdown:

```text
Opslagaccount / container
- KdG CSS - La Coruna logger
- Test logger account
- Handmatig / tijdelijk
```

## Welke velden betekenen wat?

- `label`: naam die je in de dropdown ziet.
- `connection_string`: veilige manier om private containers te lezen.
- `container_url`: container-URL of SAS-URL. Dit mag zonder SAS alleen als de container publiek leesbaar is.
- `container`: containernaam die hoort bij de connection string.
- `prefix`: optioneel basispad binnen de container.

Voor jouw huidige container is dit:

```text
container_url = https://storagekdgcss.blob.core.windows.net/cssinputcontainer1-parquet
container = cssinputcontainer1-parquet
```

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

## GitHub en Streamlit Cloud

Zorg dat je repo deze structuur heeft:

```text
j1939-streamlit-dashboard/
├── app.py
├── requirements.txt
├── README.md
├── Dockerfile
├── .streamlit/
│   └── secrets.toml.example
└── scripts/
    └── generate_sample_data.py
```

In Streamlit Community Cloud zet je je echte secrets onder:

```text
Manage app → Settings → Secrets
```

Plak daar de `[storage_accounts.<naam>]` blokken. Herstart daarna de app.
