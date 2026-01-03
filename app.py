import os
import re
import json
import threading
import requests
import urllib3
from flask import Flask, render_template_string, jsonify
from datetime import datetime
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()

# Disable SSL warnings
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

app = Flask(__name__)

# --- Configuration ---
# Load the configuration string from the environment variable ARGOCD_ENVIRONMENTS
# The placeholder string remains for local testing if the variable is not set
ENVIRONMENTS = os.getenv('ARGOCD_ENVIRONMENTS')

if not ENVIRONMENTS:
    # Check if we are in a build/CI environment where we might want to skip this check or handle it differently
    # For now, we'll just log a warning and use a dummy value to prevent crash on startup, 
    # but the dashboard will be empty.
    print("WARNING: ARGOCD_ENVIRONMENTS environment variable is not set.")
    print("Please create a .env file or set the variable. See README.md for details.")
    ENVIRONMENTS = "" 


REFRESH_INTERVAL = int(os.getenv('REFRESH_INTERVAL', '300'))
MAX_WORKERS = int(os.getenv('MAX_WORKERS', '10'))

# Shared data storage
all_apps_data = []
data_lock = threading.Lock()

# --- Logic & Helpers ---

IGNORE_PATTERNS = {
    'init_containers': [r'^init-', r'-init$', r'^.*-init-.*$'],
    'job_containers': [
        r'^job-', r'^migration-', r'^migrate-', r'^setup-', r'^backup-', 
        r'^.*-migration$', r'^.*-job$', 
        r'^before-', r'^pre-', r'.*-hook$', r'hook-.*'
    ],
    'databases': [r'postgres', r'mysql', r'redis', r'mongodb', r'mariadb', r'cassandra', r'elasticsearch'],
    'sidecars': [r'istio-', r'envoy', r'sidecar-', r'^.*-proxy$', r'linkerd', r'splunk', r'fluentd', r'dynatrace', r'dt-', r'oneagent'],
    'utilities': [r'busybox', r'alpine', r'curl', r'wait-for', r'liquibase', r'flyway', r'nginx', r'haproxy']
}

def should_ignore_image(image_name):
    image_lower = image_name.lower()
    for category, patterns in IGNORE_PATTERNS.items():
        for pattern in patterns:
            if re.search(pattern, image_lower):
                return True, category
    return False, None

def clean_version(version):
    if not version or version == 'N/A': return version
    version = re.sub(r'@sha256:.*$', '', version)
    if len(version) > 40 and re.match(r'^[a-f0-9]+$', version):
        version = version[:12] + '...'
    return version

def extract_smart_version(images, app_name_hint=''):
    """
    Enhanced version extraction with better filtering for monitoring tools and sidecars
    """
    if not images: return 'N/A', None
    
    candidates = []
    
    for image in images:
        if ':' in image: 
            image_name, tag = image.rsplit(':', 1)
        else: 
            image_name, tag = image, 'latest'
        
        # Clean the image name
        short_image_name = image_name.split('/')[-1]
        
        should_ignore, category = should_ignore_image(short_image_name)
        
        if should_ignore:
            continue

        # Scoring System
        score = 0
        
        # Exact match with app name (highest priority)
        if app_name_hint and short_image_name.lower() == app_name_hint.lower():
            score += 100
        # Partial match (image contains app name)
        elif app_name_hint and app_name_hint.lower() in short_image_name.lower():
            score += 50
        # Reverse partial (app name contains image name)
        elif app_name_hint and short_image_name.lower() in app_name_hint.lower():
            score += 25
            
        candidates.append({
            'image': image,
            'name': short_image_name,
            'tag': clean_version(tag),
            'score': score
        })
    
    if candidates:
        # Sort by score (descending), then by length (shorter is usually main app)
        candidates.sort(key=lambda x: (x['score'], -len(x['name'])), reverse=True)
        selected = candidates[0]
        return selected['tag'], {'selected': selected, 'all_candidates': candidates}
    
    # Fallback
    if images:
        first_image = images[0]
        tag = first_image.split(':')[-1] if ':' in first_image else 'latest'
        return clean_version(tag), {'fallback': True}
        
    return 'N/A', None

def parse_environments():
    envs = {}
    
    # Iterate through each environment configuration string
    for env_config in ENVIRONMENTS.split(','):
        env_config = env_config.strip()
        if not env_config: continue

        # Initialize defaults
        app_prefix = ''
        namespace_filter = None
        clean_env_config = env_config
        
        # --- 1. Extract and Remove Optional Parameters ---
        prefix_match = re.search(r'"APP_NAME_PREFIX":"([^"]*)"', env_config)
        if prefix_match:
            app_prefix = prefix_match.group(1)
        
        ns_match = re.search(r'"NAMESPACE_FILTER":"([^"]*)"', env_config)
        if ns_match:
            namespace_filter = ns_match.group(1)

        # CRITICAL FIX: Find the start of the parameter block and truncate the string 
        param_start_index = clean_env_config.find(':"NAMESPACE_FILTER"')
        if param_start_index == -1:
            param_start_index = clean_env_config.find(':"APP_NAME_PREFIX"')

        if param_start_index != -1:
            # Truncate the string *before* the problematic colon, leaving the clean token
            clean_env_config = clean_env_config[:param_start_index]
        
        # --- 2. Two-Stage Splitting for NAME:SERVER:TOKEN ---
        
        # Stage 2a: Split off the Name (using the first colon)
        parts = clean_env_config.split(':', 1)
        
        if len(parts) != 2:
            print(f"Warning: Skipping malformed environment config (Split 1 failed): {env_config}")
            continue

        env_name = parts[0].strip()
        server_and_token = parts[1].strip() # e.g. 'https://argo.hmg.com:TOKEN'
        
        # Stage 2b: Split the SERVER:TOKEN part (using the last colon)
        server_parts = server_and_token.rsplit(':', 1)
        
        if len(server_parts) == 2:
            server = server_parts[0].strip()
            token = server_parts[1].strip()
            
            # Final check to ensure server URL has a protocol
            if not server.startswith('http'):
                server = 'https:' + server

            envs[env_name] = {
                'server': server, 
                'token': token, 
                'app_name_prefix': app_prefix, 
                'namespace_filter': namespace_filter
            }
        else:
            print(f"Warning: Skipping malformed environment config (Split 2 failed): {env_config}")
            continue

    return envs


def get_argocd_applications_single(env_name, config):
    try:
        headers = {'Authorization': f'Bearer {config["token"]}', 'Content-Type': 'application/json'}
        # config["server"] is now correctly extracted, e.g., 'https://argo.hmg.com'
        url = f'{config["server"]}/api/v1/applications' 
        response = requests.get(url, headers=headers, verify=False, timeout=15)
        if response.status_code == 200:
            return env_name, response.json().get('items', []), None
        else:
            return env_name, [], f"HTTP {response.status_code}"
    except Exception as e:
        # Changed print statement to include the full server URL for better debugging
        return env_name, [], f"Invalid URL {config['server']}: {str(e)}"

def parse_application_data(apps, environment, app_name_prefix='', namespace_filter=None):
    parsed_apps = []
    for app in apps:
        try:
            metadata = app.get('metadata', {})
            spec = app.get('spec', {})
            status = app.get('status', {})
            app_name = metadata.get('name', 'Unknown')
            namespace = spec.get('destination', {}).get('namespace', 'N/A')
            
            # CRITICAL FIX: Apply namespace filter first
            if namespace_filter and namespace != namespace_filter:
                continue
            
            # CRITICAL FIX: Apply app name prefix filter
            if app_name_prefix and not app_name.startswith(app_name_prefix):
                continue
            
            # Clean up display name by removing prefix
            display_name = app_name
            if app_name_prefix and app_name.startswith(app_name_prefix):
                display_name = app_name[len(app_name_prefix):]
            
            summary = status.get('summary', {})
            version, version_metadata = extract_smart_version(summary.get('images', []), display_name)
            
            if version == 'N/A' and 'targetRevision' in spec.get('source', {}):
                version = clean_version(spec['source']['targetRevision'])
            
            parsed_apps.append({
                'name': display_name,
                'environment': environment,
                'version': version,
                'sync_status': status.get('sync', {}).get('status', 'Unknown'),
                'health_status': status.get('health', {}).get('status', 'Unknown'),
                'namespace': namespace,
                'version_metadata': version_metadata
            })
        except Exception as e:
            print(f"Error parsing app in {environment}: {e}")
            continue
    return parsed_apps

def fetch_all_environments():
    global all_apps_data
    environments = parse_environments()
    print(f"🚀 Starting fetch from {len(environments)} environments")
    
    with data_lock:
        all_apps_data = []
        
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        future_to_env = {executor.submit(get_argocd_applications_single, e, c): e for e, c in environments.items()}
        for future in as_completed(future_to_env):
            env_name, apps, error = future.result()
            if error:
                # The error message from get_argocd_applications_single now includes the server URL
                print(f"❌ {env_name}: {error}") 
            else:
                config = environments[env_name]
                parsed = parse_application_data(apps, env_name, config['app_name_prefix'], config['namespace_filter'])
                with data_lock:
                    all_apps_data.extend(parsed)
                print(f"✅ {env_name}: {len(parsed)} apps")
    print(f"🎉 Fetch complete: {len(all_apps_data)} total apps")

def background_refresh_loop():
    while True:
        try:
            fetch_all_environments()
        except Exception as e:
            print(f"❌ Background refresh error: {e}")
        threading.Event().wait(REFRESH_INTERVAL)

# --- HTML Template (unchanged for brevity) ---
# NOTE: The full template is contained within the triple-quoted string below.
HTML_TEMPLATE = r"""
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>ArgoCD Version Dashboard</title>
    <style>
        * { margin: 0; padding: 0; box-sizing: border-box; }
        
        body {
            font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            min-height: 100vh;
            padding: 10px;
            font-size: 14px;
        }
        
        .container { max-width: 100%; margin: 0 auto; }
        
        .header {
            background: white;
            border-radius: 6px;
            padding: 8px 15px;
            margin-bottom: 8px;
            box-shadow: 0 2px 4px rgba(0,0,0,0.05);
            display: flex;
            justify-content: space-between;
            align-items: center;
        }

        h1 { font-size: 1.2em; color: #333; margin: 0; }
        
        .loading-status {
            display: inline-flex;
            align-items: center;
            gap: 6px;
            padding: 2px 8px;
            background: #ffc107;
            color: #333;
            border-radius: 12px;
            font-size: 0.75em;
            font-weight: 600;
        }

        .loading-status.complete { background: #28a745; color: white; }

        .spinner {
            width: 10px; height: 10px;
            border: 2px solid rgba(0,0,0,0.1);
            border-top-color: currentColor;
            border-radius: 50%;
            animation: spin 0.8s linear infinite;
        }

        @keyframes spin { to { transform: rotate(360deg); } }

        .env-selector-container {
            background: white;
            border-radius: 6px;
            padding: 8px 12px;
            margin-bottom: 8px;
            box-shadow: 0 2px 4px rgba(0,0,0,0.05);
        }

        .env-selector-header {
            display: flex;
            justify-content: space-between;
            align-items: center;
            margin-bottom: 6px;
        }

        .env-selector-title { font-size: 0.95em; font-weight: 600; }

        .selected-count {
            background: #667eea; color: white;
            padding: 2px 6px; border-radius: 10px;
            font-size: 0.7em;
        }

        .quick-actions {
            display: flex; gap: 4px; flex-wrap: wrap; margin-bottom: 6px;
        }

        .btn {
            padding: 3px 8px;
            font-size: 0.75em;
            border-radius: 4px;
            border: none;
            cursor: pointer;
            font-weight: 600;
            transition: all 0.2s;
        }

        .btn-primary { background: #667eea; color: white; }
        .btn-primary:hover { background: #5568d3; }
        .btn-secondary { background: #e9ecef; color: #444; }
        .btn-warning { background: #ffc107; color: #333; }
        .btn-success { background: #28a745; color: white; }

        .env-grid {
            display: grid;
            grid-template-columns: repeat(auto-fill, minmax(110px, 1fr));
            gap: 4px;
            max-height: 120px;
            overflow-y: auto;
            padding-right: 5px;
        }

        .env-grid::-webkit-scrollbar { width: 6px; }
        .env-grid::-webkit-scrollbar-thumb { background: #ccc; border-radius: 3px; }

        .env-checkbox {
            display: flex;
            align-items: center;
            background: #f8f9fa;
            border-radius: 4px;
            padding: 2px 6px;
            cursor: pointer;
            border: 1px solid transparent;
            font-size: 0.75em;
        }

        .env-checkbox:hover { background: #e9ecef; }
        .env-checkbox.selected { background: #e7f3ff; border-color: #667eea; }

        .env-checkbox input[type="checkbox"] {
            margin-right: 6px; width: 12px; height: 12px; accent-color: #667eea;
        }

        .env-checkbox label { cursor: pointer; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }

        .tabs {
            background: white; border-radius: 6px; padding: 4px;
            margin-bottom: 8px; display: flex; gap: 4px;
        }

        .tab {
            flex: 1; padding: 5px; border: none; border-radius: 4px;
            font-size: 0.85em; font-weight: 600; cursor: pointer;
            background: #f8f9fa; color: #555;
        }

        .tab:hover { background: #e9ecef; }
        .tab.active { background: #667eea; color: white; }
        .tab-content { display: none; }
        .tab-content.active { display: block; }

        .filters {
            background: white; border-radius: 6px; padding: 6px 10px;
            margin-bottom: 8px; display: flex; gap: 8px; align-items: center;
        }

        .filter-group { display: flex; gap: 6px; width: 100%; }
        .filter-group input, .filter-group select {
            padding: 4px 8px; border: 1px solid #ccc; border-radius: 4px;
            font-size: 0.85em; height: 28px;
        }
        .filter-group input { flex: 1; }

        .stats {
            display: grid; grid-template-columns: repeat(4, 1fr); gap: 8px; margin-bottom: 8px;
        }

        .stat-card {
            background: white; border-radius: 6px; padding: 8px;
            text-align: center; box-shadow: 0 2px 4px rgba(0,0,0,0.05);
        }

        .stat-number { font-size: 1.4em; font-weight: bold; color: #667eea; line-height: 1; }
        .stat-label { color: #666; font-size: 0.7em; text-transform: uppercase; }

        .table-container {
            background: white; border-radius: 6px; padding: 0;
            box-shadow: 0 2px 4px rgba(0,0,0,0.05);
            overflow-x: auto;
            height: calc(100vh - 380px);
            overflow-y: auto;
        }

        table { width: 100%; border-collapse: collapse; font-size: 0.85em; }
        
        thead { position: sticky; top: 0; z-index: 10; background: #f8f9fa; }
        
        th {
            padding: 8px; text-align: left; font-weight: 600;
            border-bottom: 2px solid #e0e0e0; color: #444; white-space: nowrap;
        }

        td { padding: 6px 8px; border-bottom: 1px solid #f0f0f0; color: #333; }
        tr:hover { background: #f8f9fa; }

        .badge { padding: 2px 8px; border-radius: 10px; font-size: 0.8em; font-weight: 600; }
        .badge-synced { background: #d4edda; color: #155724; }
        .badge-outofsync { background: #fff3cd; color: #856404; }
        .badge-unknown { background: #e2e3e5; color: #383d41; }
        
        .version-tag {
            font-family: monospace; background: #f0f0f0;
            padding: 2px 6px; border-radius: 3px; color: #667eea;
            font-size: 0.9em;
        }
        
        .mismatch-indicator {
            display: inline-block; width: 6px; height: 6px;
            border-radius: 50%; background: #dc3545; margin-right: 6px;
        }
        
        .match-indicator {
            display: inline-block; width: 6px; height: 6px;
            border-radius: 50%; background: #28a745; margin-right: 6px;
        }

        .version-mismatch-row { background: #fff5f5 !important; }
        .comparison-notice {
            padding: 6px 10px; font-size: 0.8em; margin-bottom: 8px;
            background: #cfe2ff; border-radius: 4px; color: #084298;
        }
        
        .download-btn {
            background: #28a745; color: white; padding: 3px 10px;
            border: none; border-radius: 4px; font-size: 0.75em; font-weight: 600;
            cursor: pointer; height: 28px;
        }
    </style>
</head>
<body>
    <div class="container">
        <div class="header">
            <h1>🚀 ArgoCD Version Dashboard</h1>
            <span class="loading-status" id="loadingStatus">
                <span class="spinner"></span>
                <span id="statusText">Loading...</span>
            </span>
        </div>
        
        <div class="env-selector-container">
            <div class="env-selector-header">
                <div class="env-selector-title">🎯 Environments</div>
                <div class="quick-actions">
                    <button class="btn btn-primary" onclick="selectAll()">All</button>
                    <button class="btn btn-secondary" onclick="clearAll()">Clear</button>
                    <button class="btn btn-warning" onclick="selectUAT()">UAT</button>
                    <button class="btn btn-warning" onclick="selectProd()">Prod</button>
                    <button class="btn btn-success" onclick="applySelection()">Apply</button>
                </div>
                <span class="selected-count" id="selectedCount">0</span>
            </div>
            
            <div class="env-grid" id="envGrid"></div>
        </div>
        
        <div class="tabs">
            <button class="tab active" onclick="switchTab(event, 'overview')">📊 Overview</button>
            <button class="tab" onclick="switchTab(event, 'comparison')">🔄 Comparison</button>
        </div>
        
        <div id="overview" class="tab-content active">
            <div class="stats">
                <div class="stat-card">
                    <div class="stat-number" id="totalApps">0</div>
                    <div class="stat-label">Apps</div>
                </div>
                <div class="stat-card">
                    <div class="stat-number" id="selectedEnvs">0</div>
                    <div class="stat-label">Envs</div>
                </div>
                <div class="stat-card">
                    <div class="stat-number" id="syncedApps">0</div>
                    <div class="stat-label">Synced</div>
                </div>
                <div class="stat-card">
                    <div class="stat-number" id="versionMismatches">0</div>
                    <div class="stat-label">Mismatch</div>
                </div>
            </div>
            
            <div class="filters">
                <div class="filter-group">
                    <input type="text" id="searchInput" placeholder="Search apps..." onkeyup="filterTable()">
                    <select id="syncFilter" onchange="filterTable()" style="max-width: 120px;">
                        <option value="">All Sync</option>
                        <option value="Synced">Synced</option>
                        <option value="OutOfSync">Out Sync</option>
                    </select>
                </div>
            </div>
            
            <div class="table-container">
                <table id="appsTable">
                    <thead>
                        <tr>
                            <th>Application</th>
                            <th>Environment</th>
                            <th>Version</th>
                            <th>Sync Status</th>
                            <th>Health</th>
                            <th>Namespace</th>
                        </tr>
                    </thead>
                    <tbody id="appsTableBody">
                        <tr><td colspan="6" style="text-align:center; padding:20px;">Waiting for data...</td></tr>
                    </tbody>
                </table>
            </div>
        </div>
        
        <div id="comparison" class="tab-content">
            <div id="comparisonNotice" class="comparison-notice" style="display: none;">
                Comparing: <strong id="comparedEnvsList"></strong>
            </div>
            
            <div class="filters">
                <div class="filter-group">
                    <input type="text" id="comparisonSearch" placeholder="Search apps..." onkeyup="filterComparison()">
                    <select id="comparisonFilter" onchange="filterComparison()" style="max-width: 150px;">
                        <option value="all">All Apps</option>
                        <option value="mismatch">Mismatch Only</option>
                        <option value="match">Match Only</option>
                    </select>
                    <button class="download-btn" onclick="downloadComparisonCSV()">CSV</button>
                </div>
            </div>
            
            <div class="table-container">
                <div id="comparisonContent">
                    <div style="text-align:center; padding:20px;">Waiting for data...</div>
                </div>
            </div>
        </div>
    </div>

    <script>
        let allApps = [];
        let selectedEnvs = new Set();
        let envList = [];

        function updateStats() {
            document.getElementById('totalApps').innerText = allApps.length;
            const synced = allApps.filter(a => a.sync_status === 'Synced').length;
            document.getElementById('syncedApps').innerText = synced;
            const uniqueEnvs = new Set(allApps.map(a => a.environment));
            if (envList.length !== uniqueEnvs.size) {
                envList = Array.from(uniqueEnvs).sort();
                renderEnvSelector();
            }
        }

        function renderEnvSelector() {
            const grid = document.getElementById('envGrid');
            grid.innerHTML = '';
            envList.forEach(env => {
                const div = document.createElement('div');
                const isSelected = selectedEnvs.has(env);
                div.className = `env-checkbox ${isSelected ? 'selected' : ''}`;
                div.onclick = (e) => toggleEnv(env, e);
                div.innerHTML = `<input type="checkbox" ${isSelected ? 'checked' : ''}><label title="${env}">${env}</label>`;
                grid.appendChild(div);
            });
            document.getElementById('selectedCount').innerText = `${selectedEnvs.size} selected`;
            document.getElementById('selectedEnvs').innerText = selectedEnvs.size;
        }

        function toggleEnv(env, event) {
            if(event.target.type !== 'checkbox') {
                const checkbox = event.currentTarget.querySelector('input');
                checkbox.checked = !checkbox.checked;
            }
            if (selectedEnvs.has(env)) selectedEnvs.delete(env);
            else selectedEnvs.add(env);
            renderEnvSelector();
        }

        function selectAll() {
            envList.forEach(env => selectedEnvs.add(env));
            renderEnvSelector();
        }
        function clearAll() {
            selectedEnvs.clear();
            renderEnvSelector();
        }
        function selectUAT() {
            selectedEnvs.clear();
            envList.filter(e => e.toUpperCase().includes('UAT')).forEach(e => selectedEnvs.add(e));
            renderEnvSelector();
        }
        function selectProd() {
            selectedEnvs.clear();
            envList.filter(e => e.toUpperCase().includes('PROD')).forEach(e => selectedEnvs.add(e));
            renderEnvSelector();
        }
        function applySelection() {
            filterTable();
            generateComparison();
            const btn = document.querySelector('.btn-success');
            const originalText = btn.innerText;
            btn.innerText = 'Updated!';
            setTimeout(() => btn.innerText = originalText, 1000);
        }

        function renderTable(apps) {
            const tbody = document.getElementById('appsTableBody');
            if (apps.length === 0) {
                tbody.innerHTML = '<tr><td colspan="6" style="text-align:center; padding:20px;">No applications found</td></tr>';
                return;
            }
            let html = '';
            apps.slice(0, 500).forEach(app => {
                const syncBadge = app.sync_status === 'Synced' ? 'badge-synced' : 'badge-outofsync';
                html += `<tr>
                    <td style="font-weight:600">${app.name}</td>
                    <td><span class="badge" style="background:#e7f3ff; color:#0056b3">${app.environment}</span></td>
                    <td><span class="version-tag">${app.version}</span></td>
                    <td><span class="badge ${syncBadge}">${app.sync_status}</span></td>
                    <td>${app.health_status}</td>
                    <td style="font-size:0.8em; color:#666">${app.namespace}</td>
                </tr>`;
            });
            tbody.innerHTML = html;
        }

        function filterTable() {
            const search = document.getElementById('searchInput').value.toLowerCase();
            const syncFilter = document.getElementById('syncFilter').value;
            const filtered = allApps.filter(app => {
                const matchesEnv = selectedEnvs.size === 0 || selectedEnvs.has(app.environment);
                const matchesSearch = app.name.toLowerCase().includes(search);
                const matchesSync = !syncFilter || app.sync_status === syncFilter;
                return matchesEnv && matchesSearch && matchesSync;
            });
            renderTable(filtered);
        }

        function generateComparison() {
            const container = document.getElementById('comparisonContent');
            const activeEnvs = Array.from(selectedEnvs).sort();
            if (activeEnvs.length === 0) {
                container.innerHTML = '<div style="padding:20px; text-align:center;">Please select environments above and click "Apply"</div>';
                document.getElementById('comparisonNotice').style.display = 'none';
                return;
            }
            document.getElementById('comparisonNotice').style.display = 'block';
            document.getElementById('comparedEnvsList').innerText = activeEnvs.join(', ');
            
            const appMap = {};
            allApps.forEach(app => {
                if (activeEnvs.includes(app.environment)) {
                    if (!appMap[app.name]) appMap[app.name] = {};
                    appMap[app.name][app.environment] = app.version;
                }
            });

            let tableHtml = '<table id="comparisonTable"><thead><tr><th>Application</th>';
            activeEnvs.forEach(env => {
                tableHtml += `<th>${env}</th>`;
            });
            tableHtml += '</tr></thead><tbody>';
            
            let mismatchCount = 0;
            const sortedAppNames = Object.keys(appMap).sort();

            sortedAppNames.forEach(appName => {
                const versions = Object.values(appMap[appName]).filter(v => v !== 'N/A');
                const isMismatch = new Set(versions).size > 1;
                
                if (isMismatch) mismatchCount++;
                
                let rowClass = '';
                if (isMismatch) rowClass = 'version-mismatch-row';
                
                tableHtml += `<tr class="${rowClass}" data-app-name="${appName}" data-mismatch="${isMismatch ? 'true' : 'false'}">
                    <td style="font-weight:600">${appName}</td>`;
                
                activeEnvs.forEach(env => {
                    const version = appMap[appName][env] || 'N/A';
                    const indicator = version !== 'N/A' && versions.length > 0 && version === versions[0] ? 'match-indicator' : 'mismatch-indicator';
                    
                    tableHtml += `<td>`;
                    if (version !== 'N/A') {
                        tableHtml += `<span class="${indicator}"></span>`;
                    }
                    tableHtml += `<span class="version-tag">${version}</span></td>`;
                });
                
                tableHtml += '</tr>';
            });

            tableHtml += '</tbody></table>';
            container.innerHTML = tableHtml;
            document.getElementById('versionMismatches').innerText = mismatchCount;
            filterComparison();
        }

        function filterComparison() {
            const search = document.getElementById('comparisonSearch').value.toLowerCase();
            const filter = document.getElementById('comparisonFilter').value;
            const table = document.getElementById('comparisonTable');
            if (!table) return;

            Array.from(table.tBodies[0].rows).forEach(row => {
                const appName = row.getAttribute('data-app-name').toLowerCase();
                const isMismatch = row.getAttribute('data-mismatch') === 'true';
                
                const matchesSearch = appName.includes(search);
                let matchesFilter = true;

                if (filter === 'mismatch' && !isMismatch) {
                    matchesFilter = false;
                } else if (filter === 'match' && isMismatch) {
                    matchesFilter = false;
                }

                row.style.display = (matchesSearch && matchesFilter) ? '' : 'none';
            });
        }
        
        function downloadComparisonCSV() {
            const activeEnvs = Array.from(selectedEnvs).sort();
            if (activeEnvs.length === 0) return;

            const appMap = {};
            allApps.forEach(app => {
                if (activeEnvs.includes(app.environment)) {
                    if (!appMap[app.name]) appMap[app.name] = {};
                    appMap[app.name][app.environment] = app.version;
                }
            });

            let csv = 'Application,' + activeEnvs.join(',') + '\n';

            Object.keys(appMap).sort().forEach(appName => {
                let row = `"${appName}"`;
                activeEnvs.forEach(env => {
                    row += `,"${appMap[appName][env] || 'N/A'}"`;
                });
                csv += row + '\n';
            });

            const blob = new Blob([csv], { type: 'text/csv;charset=utf-8;' });
            const link = document.createElement("a");
            if (link.download !== undefined) { 
                const url = URL.createObjectURL(blob);
                link.setAttribute("href", url);
                link.setAttribute("download", "argocd_comparison_" + new Date().toISOString().slice(0, 10) + ".csv");
                link.style.visibility = 'hidden';
                document.body.appendChild(link);
                link.click();
                document.body.removeChild(link);
            }
        }
        
        async function fetchData() {
            try {
                const response = await fetch('/api/stream');
                const data = await response.json();
                allApps = data.applications;
                updateStats();
                applySelection();
                document.getElementById('loadingStatus').classList.add('complete');
                document.getElementById('statusText').innerText = `Updated (${allApps.length} apps)`;
            } catch (error) {
                console.error('Failed to fetch data:', error);
                document.getElementById('statusText').innerText = 'Error loading data';
                document.getElementById('loadingStatus').style.background = '#dc3545';
                document.getElementById('loadingStatus').style.color = 'white';
            }
        }
        
        function switchTab(event, tabId) {
            document.querySelectorAll('.tab-content').forEach(content => content.classList.remove('active'));
            document.querySelectorAll('.tab').forEach(tab => tab.classList.remove('active'));

            document.getElementById(tabId).classList.add('active');
            event.currentTarget.classList.add('active');
            
            if (tabId === 'comparison') {
                generateComparison();
            }
        }
        
        setInterval(fetchData, {{ REFRESH_INTERVAL }} * 1000);
        fetchData();
        
    </script>
</body>
</html>
"""

@app.route('/')
def index():
    """Render the dashboard"""
    return render_template_string(HTML_TEMPLATE, REFRESH_INTERVAL=REFRESH_INTERVAL)

@app.route('/api/stream')
def api_stream():
    """Stream current data state"""
    with data_lock:
        current_data = list(all_apps_data)
    
    # Get unique environments
    environments = list(set(app['environment'] for app in current_data))
    
    # Check if all environments have reported (simple heuristic)
    expected_envs = len(parse_environments())
    complete = len(environments) >= expected_envs
    
    return jsonify({
        'applications': current_data,
        'environments': sorted(environments),
        'complete': complete,
        'count': len(current_data),
        'timestamp': datetime.now().isoformat()
    })

@app.route('/health')
def health():
    """Health check endpoint"""
    with data_lock:
        app_count = len(all_apps_data)
    
    return jsonify({
        'status': 'healthy',
        'timestamp': datetime.now().isoformat(),
        'total_apps': app_count
    })

if __name__ == '__main__':
    print("=" * 80)
    print("ArgoCD Multi-Environment Dashboard - NAMESPACE FILTER ENABLED")
    print("=" * 80)
    
    environments = parse_environments()
    print(f"Configured Environments: {len(environments)}")
    for env_name, config in environments.items():
        filter_info = []
        if config.get('namespace_filter'):
            filter_info.append(f"namespace filter: {config['namespace_filter']}")
        if config.get('app_name_prefix'):
            filter_info.append(f"app prefix: {config['app_name_prefix']}")
            
        if filter_info:
            print(f"  - {env_name} ({', '.join(filter_info)})")
        else:
            print(f"  - {env_name}")
    
    print(f"Refresh Interval: {REFRESH_INTERVAL} seconds")
    print(f"Max Parallel Workers: {MAX_WORKERS}")
    print("=" * 80)
    
    # Start initial fetch in background
    initial_thread = threading.Thread(target=fetch_all_environments, daemon=True)
    initial_thread.start()
    print("🚀 Initial data fetch started in background")
    
    # Start background refresh loop
    refresh_thread = threading.Thread(target=background_refresh_loop, daemon=True)
    refresh_thread.start()
    print("🔄 Background refresh loop started")
    
    print(f"Dashboard: http://0.0.0.0:5000")
    print("=" * 80)
    print("💡 Data will appear progressively as each environment responds!")
    print("💡 Check console for any remaining connection/authorization (401) errors.")
    print("=" * 80)
    
    app.run(host='0.0.0.0', port=5000, debug=False, threaded=True)