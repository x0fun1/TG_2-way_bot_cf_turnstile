const verificationForm = document.getElementById('verification');
const statusMessage = document.getElementById('status');
const retryLink = document.getElementById('retry');

if (verificationForm.clientWidth < 300) {
  verificationForm.querySelector('.cf-turnstile').dataset.size = 'compact';
}

const loadingTimeout = window.setTimeout(turnstileUnavailable, 15000);

function turnstileNeedsInput() {
  window.clearTimeout(loadingTimeout);
  statusMessage.textContent = '请按下方提示完成验证。';
  retryLink.hidden = true;
}

function turnstileUnavailable() {
  window.clearTimeout(loadingTimeout);
  statusMessage.textContent = '验证暂时无法完成，请重试。也可以在系统浏览器里重新打开此链接。';
  retryLink.hidden = false;
}

function turnstilePassed(token) {
  window.clearTimeout(loadingTimeout);
  statusMessage.textContent = '正在确认验证结果…';
  retryLink.hidden = true;
  verificationForm.elements.namedItem('response').value = token;
  verificationForm.submit();
}
