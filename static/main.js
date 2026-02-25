const dropZone = document.getElementById('drop-zone');
const fileInput = document.getElementById('file-input');
const label     = document.getElementById('selected-filename');

dropZone.addEventListener('dragover', e => {
    e.preventDefault();
    dropZone.classList.add('dragover');
});

dropZone.addEventListener('dragleave', () => {
    dropZone.classList.remove('dragover');
});

dropZone.addEventListener('drop', e => {
    e.preventDefault();
    dropZone.classList.remove('dragover');
    if (e.dataTransfer.files.length) {
        fileInput.files = e.dataTransfer.files;
        showName(e.dataTransfer.files[0].name);
    }
});

fileInput.addEventListener('change', () => {
    if (fileInput.files.length) showName(fileInput.files[0].name);
});

function showName(name) {
    label.style.display = 'block';
    label.textContent = name;
}

if (document.referrer.includes('/upload')) {
    showToast('Archivo subido correctamente');
}

function showToast(msg) {
    const toast = document.getElementById('toast');
    document.getElementById('toast-msg').textContent = msg;
    toast.classList.add('show');
    setTimeout(() => toast.classList.remove('show'), 3000);
}