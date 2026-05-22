// STATE MANAGEMENT
const state = {
    logs: [],
    maxLogs: 200,
    currentFilter: 'all',
    metrics: {
        sent: 0,
        received: 0,
        retry: 0,
        dlt: 0
    }
};

// DOM ELEMENTS
const dom = {
    statusBadge: document.getElementById('connection-status'),
    statusText: document.querySelector('#connection-status .status-text'),
    logsContainer: document.getElementById('console-logs'),
    btnClearConsole: document.getElementById('btn-clear-console'),
    btnResetMetrics: document.getElementById('btn-reset-metrics'),
    filterButtons: document.querySelectorAll('.filter-bar .filter-btn'),
    
    // Metrics
    metricSent: document.getElementById('metric-sent'),
    metricReceived: document.getElementById('metric-received'),
    metricRetry: document.getElementById('metric-retry'),
    metricDlt: document.getElementById('metric-dlt'),
    
    // Scenario 1: Simple
    inputSimple: document.getElementById('simple-msg-input'),
    btnSendSimple: document.getElementById('btn-send-simple'),
    
    // Scenario 2: JSON
    inputJson: document.getElementById('json-msg-input'),
    btnSendJson: document.getElementById('btn-send-json'),
    
    // Scenario 3: Retry & DLT
    inputRetry: document.getElementById('retry-msg-input'),
    btnSendRetrySuccess: document.getElementById('btn-send-retry-success'),
    btnSendRetryFail: document.getElementById('btn-send-retry-fail'),
    
    // Scenario 4: Transactions
    btnSendTxCommit: document.getElementById('btn-send-tx-commit'),
    btnSendTxRollback: document.getElementById('btn-send-tx-rollback'),
    
    // Scenario 5: Partition
    inputPartitionKey: document.getElementById('partition-key-input'),
    inputPartitionMsg: document.getElementById('partition-msg-input'),
    btnSendPartition: document.getElementById('btn-send-partition'),
    quickPartitionBtns: document.querySelectorAll('.btn-quick-p')
};

// WEBSOCKET & STOMP CLIENT
let stompClient = null;

function connectWebSocket() {
    updateStatus('connecting', 'Đang kết nối WebSocket...');
    
    // Fallback to native websocket if SockJS isn't available, but we use SockJS as primary
    const socket = new SockJS('/ws-logs');
    stompClient = Stomp.over(socket);
    
    // Disable STOMP debug logs in browser console to keep it clean
    stompClient.debug = null;

    stompClient.connect({}, 
        // Success Callback
        function (frame) {
            updateStatus('connected', 'WebSocket Connected');
            addSystemLog('Hệ thống', 'Kết nối WebSocket thành công. Đang lắng nghe sự kiện...');
            
            // Subscribe to real-time logs
            stompClient.subscribe('/topic/logs', function (logMessage) {
                const logData = JSON.parse(logMessage.body);
                appendLog(logData);
            });
            
            // Subscribe to real-time metrics updates
            stompClient.subscribe('/topic/metrics/sent', function (msg) {
                updateMetricDisplay('sent', parseInt(msg.body));
            });
            stompClient.subscribe('/topic/metrics/received', function (msg) {
                updateMetricDisplay('received', parseInt(msg.body));
            });
            stompClient.subscribe('/topic/metrics/retry', function (msg) {
                updateMetricDisplay('retry', parseInt(msg.body));
            });
            stompClient.subscribe('/topic/metrics/dlt', function (msg) {
                updateMetricDisplay('dlt', parseInt(msg.body));
            });
        }, 
        // Error Callback (Reconnection attempt)
        function (error) {
            updateStatus('disconnected', 'Mất kết nối. Thử lại sau 5s...');
            addSystemLog('Lỗi', 'Mất kết nối WebSocket: ' + error, 'error');
            setTimeout(connectWebSocket, 5000);
        }
    );
}

function updateStatus(status, text) {
    dom.statusBadge.className = `status-badge status-${status}`;
    dom.statusText.textContent = text;
}

// LOG HANDLING
function appendLog(log) {
    state.logs.push(log);
    if (state.logs.length > state.maxLogs) {
        state.logs.shift();
    }
    
    renderLogs();
}

function addSystemLog(title, message, type = 'info') {
    const time = new Date().toTimeString().split(' ')[0] + '.' + String(new Date().getMilliseconds()).padStart(3, '0');
    const systemLog = {
        timestamp: time,
        category: 'SYSTEM',
        message: `${title}: ${message}`,
        type: type
    };
    appendLog(systemLog);
}

function getLogClass(category) {
    const cat = category.toUpperCase();
    if (cat.includes('PRODUCER')) return 'log-producer';
    if (cat.includes('CONSUMER')) return 'log-consumer';
    if (cat.includes('RETRY')) return 'log-retry';
    if (cat.includes('DLT')) return 'log-dlt';
    if (cat.includes('TX') || cat.includes('TRANSACTION')) return 'log-tx';
    if (cat.includes('CONCURRENCY') || cat.includes('PARTITION')) return 'log-concurrency';
    return 'log-system';
}

function renderLogs() {
    dom.logsContainer.innerHTML = '';
    
    const filteredLogs = state.logs.filter(log => {
        if (state.currentFilter === 'all') return true;
        
        const cat = log.category.toUpperCase();
        const filter = state.currentFilter.toUpperCase();
        
        if (filter === 'RETRY') {
            return cat.includes('RETRY') || cat.includes('DLT');
        }
        if (filter === 'TX') {
            return cat.includes('TX') || cat.includes('TRANSACTION');
        }
        if (filter === 'CONCURRENCY') {
            return cat.includes('CONCURRENCY') || cat.includes('PARTITION');
        }
        
        return cat.includes(filter);
    });

    filteredLogs.forEach(log => {
        const entry = document.createElement('div');
        entry.className = `log-entry ${getLogClass(log.category)}`;
        
        // Handle timestamps that might already be formatted or raw
        const timeDisplay = log.timestamp.includes(' ') ? log.timestamp.split(' ')[1] : log.timestamp;
        
        entry.innerHTML = `
            <span class="log-time">[${timeDisplay}]</span>
            <span class="log-tag">${log.category}</span>
            <span class="log-text">${escapeHtml(log.message)}</span>
        `;
        dom.logsContainer.appendChild(entry);
    });

    // Auto-scroll to bottom
    dom.logsContainer.scrollTop = dom.logsContainer.scrollHeight;
}

function escapeHtml(text) {
    return text
        .replace(/&/g, "&amp;")
        .replace(/</g, "&lt;")
        .replace(/>/g, "&gt;")
        .replace(/"/g, "&quot;")
        .replace(/'/g, "&#039;");
}

// METRICS
async function fetchMetrics() {
    try {
        const response = await fetch('/api/kafka/metrics');
        if (response.ok) {
            const data = await response.json();
            Object.keys(data).forEach(key => {
                updateMetricDisplay(key, data[key]);
            });
        }
    } catch (e) {
        console.error('Error fetching metrics', e);
    }
}

function updateMetricDisplay(metric, value) {
    state.metrics[metric] = value;
    let element;
    if (metric === 'sent') element = dom.metricSent;
    else if (metric === 'received') element = dom.metricReceived;
    else if (metric === 'retry') element = dom.metricRetry;
    else if (metric === 'dlt') element = dom.metricDlt;
    
    if (element) {
        element.textContent = value;
        // Trigger small bounce animation
        element.style.transform = 'scale(1.15)';
        setTimeout(() => element.style.transform = 'scale(1)', 150);
    }
}

// API CALLS (TRIGGER PRODUCERS)
async function sendPost(url, params = {}, body = null) {
    try {
        const query = new URLSearchParams(params).toString();
        const fetchUrl = query ? `${url}?${query}` : url;
        
        const options = {
            method: 'POST'
        };
        
        if (body) {
            options.headers = { 'Content-Type': 'application/json' };
            options.body = typeof body === 'string' ? body : JSON.stringify(body);
        }
        
        const response = await fetch(fetchUrl, options);
        if (!response.ok) {
            throw new Error(`HTTP Error: ${response.status}`);
        }
        return true;
    } catch (error) {
        addSystemLog('Lỗi API', `Không thể gọi endpoint: ${url}. Lỗi: ${error.message}`, 'error');
        return false;
    }
}

// EVENT LISTENERS SETUP
function setupEventListeners() {
    // Clear Console
    dom.btnClearConsole.addEventListener('click', () => {
        state.logs = [];
        renderLogs();
        addSystemLog('Hệ thống', 'Đã xóa màn hình console.');
    });

    // Reset Metrics
    dom.btnResetMetrics.addEventListener('click', () => {
        sendPost('/api/kafka/metrics/reset');
    });

    // Filter Buttons
    dom.filterButtons.forEach(btn => {
        btn.addEventListener('click', (e) => {
            dom.filterButtons.forEach(b => b.classList.remove('active'));
            btn.classList.add('active');
            state.currentFilter = btn.dataset.filter;
            renderLogs();
        });
    });

    // Scenario 1: Simple Message
    dom.btnSendSimple.addEventListener('click', () => {
        const msg = dom.inputSimple.value.trim();
        if (msg) {
            sendPost('/api/kafka/simple', { message: msg });
        }
    });

    // Scenario 2: JSON Message
    dom.btnSendJson.addEventListener('click', () => {
        try {
            const rawJson = dom.inputJson.value.trim();
            // Validate JSON before sending
            const parsed = JSON.parse(rawJson);
            
            // Randomize order ID to make logs look dynamic
            parsed.orderId = 'ORD-' + Math.floor(10000 + Math.random() * 90000);
            parsed.timestamp = Date.now();
            dom.inputJson.value = JSON.stringify(parsed, null, 2);
            
            sendPost('/api/kafka/json', {}, parsed);
        } catch (e) {
            alert('JSON không hợp lệ! Vui lòng kiểm tra lại cấu trúc.');
        }
    });

    // Scenario 3: Retry & DLT (Success vs Fail)
    dom.btnSendRetrySuccess.addEventListener('click', () => {
        const msg = dom.inputRetry.value.trim();
        if (msg) {
            // Ensure message doesn't contain error keywords for success
            let cleanMsg = msg.replace(/fail/gi, 'ok').replace(/error/gi, 'ok');
            if (cleanMsg === msg && !msg.toLowerCase().includes('ok')) {
                cleanMsg = msg + " [status: OK]";
            }
            dom.inputRetry.value = cleanMsg;
            sendPost('/api/kafka/retry', { message: cleanMsg });
        }
    });

    dom.btnSendRetryFail.addEventListener('click', () => {
        const msg = dom.inputRetry.value.trim();
        if (msg) {
            // Ensure message contains trigger word
            let failMsg = msg;
            if (!msg.toLowerCase().includes('fail') && !msg.toLowerCase().includes('error')) {
                failMsg = msg + " - [TRIGGER FAIL]";
            }
            dom.inputRetry.value = failMsg;
            sendPost('/api/kafka/retry', { message: failMsg });
        }
    });

    // Scenario 4: Transactions
    dom.btnSendTxCommit.addEventListener('click', () => {
        const inputs = document.querySelectorAll('.tx-msg');
        const messages = Array.from(inputs).map(inp => inp.value.trim()).filter(val => val);
        if (messages.length > 0) {
            sendPost('/api/kafka/transaction', {}, {
                messages: messages,
                shouldRollback: false
            });
        }
    });

    dom.btnSendTxRollback.addEventListener('click', () => {
        const inputs = document.querySelectorAll('.tx-msg');
        const messages = Array.from(inputs).map(inp => inp.value.trim()).filter(val => val);
        if (messages.length > 0) {
            sendPost('/api/kafka/transaction', {}, {
                messages: messages,
                shouldRollback: true
            });
        }
    });

    // Scenario 5: Partition & Concurrency
    dom.btnSendPartition.addEventListener('click', () => {
        const key = dom.inputPartitionKey.value.trim();
        const msg = dom.inputPartitionMsg.value.trim();
        if (msg) {
            sendPost('/api/kafka/partition', { key: key, message: msg });
        }
    });

    dom.quickPartitionBtns.forEach(btn => {
        btn.addEventListener('click', () => {
            let key = btn.dataset.key;
            if (key === "") {
                // Generate a random key
                key = 'rand-' + ['X', 'Y', 'Z'][Math.floor(Math.random() * 3)];
            }
            dom.inputPartitionKey.value = key;
            const message = `Tin nhắn gửi nhanh lúc ${new Date().toLocaleTimeString()}`;
            dom.inputPartitionMsg.value = message;
            
            // Auto send
            sendPost('/api/kafka/partition', { key: key, message: message });
        });
    });
}

// INITIALIZATION
window.addEventListener('DOMContentLoaded', () => {
    setupEventListeners();
    fetchMetrics();
    connectWebSocket();
});
