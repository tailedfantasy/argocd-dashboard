# ArgoCD Version Dashboard

A lightweight dashboard to visualize and compare application versions across multiple ArgoCD environments (e.g., UAT, PROD).

## Features
- 📊 **Unified View**: See all your apps from multiple ArgoCD instances in one place.
- 🔍 **Smart Versioning**: Automatically extracts clean version tags (removing SHA hashes, etc.).
- 🔄 **Comparison Mode**: Highlight version mismatches between environments.
- ⚡ **Real-time Sync**: Auto-refreshes data at configurable intervals.

## Prerequisites
- Python 3.9+
- Pip (Python package manager)

## Setup

1. **Clone the repository**:
   ```bash
   git clone <your-repo-url>
   cd argocd-dashboard
   ```

2. **Install dependencies**:
   ```bash
   pip install -r requirements.txt
   ```

3. **Configure Environment Variables**:
   Copy the example environment file:
   ```bash
   cp .env.example .env
   ```
   
   Open `.env` and configure your ArgoCD instances. The format is:
   ```
   ARGOCD_ENVIRONMENTS=NAME:SERVER_URL:TOKEN,NAME2:SERVER_URL2:TOKEN2
   ```
   
   - `NAME`: A friendly name for the environment (e.g., UAT, PROD).
   - `SERVER_URL`: The full URL to your ArgoCD server (e.g., https://argocd.example.com).
   - `TOKEN`: Your ArgoCD authentication token.
   
   **How to get an ArgoCD Token:**
   - Log in to ArgoCD via CLI: `argocd login <server>`
   - Generate a token: `argocd account generate-token` (requires appropriate permissions).

4. **(Optional) Advanced Configuration**:
   You can tweak other settings in `.env`:
   - `REFRESH_INTERVAL`: How often to fetch new data (in seconds).
   - `MAX_WORKERS`: Number of parallel threads for fetching data.

## Running the Dashboard

Start the application:
```bash
python app.py
```
The dashboard will be available at `http://localhost:5000` (or the port Flask chooses).

## Security Note
- **Never commit your `.env` file.** It is added to `.gitignore` by default.
- This dashboard runs in read-only mode regarding ArgoCD data (it only fetches application status).

## License
MIT
