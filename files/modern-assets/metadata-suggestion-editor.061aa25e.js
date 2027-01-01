(function(){
function metadataSuggestionNormalizeValue(field,value){
if(field === 'genres')return adminMetadataNormalizeListInput(Array.isArray(value)? value.join(', '):value,8);
if(field === 'tags')return adminMetadataNormalizeListInput(Array.isArray(value)? value.join(', '):value,16);
if(field === 'languages')return normalizeContentMetadataLanguagesClient(value);
if(field === 'screenshots')return normalizeContentMetadataScreenshotUrlsClient(value,8);
if(field === 'score'){
if(value === '' || value === null || value === undefined)return '';
const number = Number(value);
return Number.isFinite(number)? String(Math.round(number)):String(value).trim();
}
return String(value === undefined || value === null ? '':value).trim();
}
function metadataSuggestionNormalizedEquals(left,right){
if(Array.isArray(left)|| Array.isArray(right))return Array.isArray(left)&& Array.isArray(right)&& left.length === right.length && left.every((value,index)=> value === right[index]);
return left === right;
}
function metadataSuggestionValueForInput(field,value){
if(Array.isArray(value))return field === 'screenshots' ? value.join('\n'):value.join(', ');
return value === undefined || value === null ? '':String(value);
}
function setMetadataSuggestionBusy(busy){
const modal = document.getElementById('metadata-suggestion-modal');
if(!modal)return;
modal.dataset.busy = busy ? '1':'0';
setMetadataSuggestionInputsDisabled(!!busy || modal.classList.contains('is-metadata-loading'));
const send = document.getElementById('metadata-suggestion-send');
if(send)send.disabled = !!busy || modal.classList.contains('is-metadata-loading')|| !collectMetadataSuggestionChanges().changedFields.length;
}
function scheduleMetadataSuggestionCoverPreview(){
clearTimeout(metadataSuggestionCoverPreviewTimer);
metadataSuggestionCoverPreviewTimer = setTimeout(()=>{
metadataSuggestionCoverPreviewTimer = null;
const input = document.getElementById('metadata-suggestion-cover');
if(!input)return;
const value = String(input.value || '').trim();
if(value && !/^https?:\/\//i.test(value))return;
setMetadataSuggestionCoverPreview(value);
},140);
};
function updateMetadataSuggestionPreview(){
const modal = document.getElementById('metadata-suggestion-modal');
if(!modal || modal.classList.contains('is-metadata-loading'))return;
const context = modal.__metadataSuggestionContext ||{};
const title = document.getElementById('metadata-suggestion-context-title');
const input = document.getElementById('metadata-suggestion-title');
if(title)title.textContent = String(input?.value || context.name || context.titleId || context.contentId || 'Selected content').trim()|| 'Selected content';
};
function updateMetadataSuggestionScreenshotsPreview(){
clearTimeout(metadataSuggestionScreenshotsPreviewTimer);
metadataSuggestionScreenshotsPreviewTimer = setTimeout(()=>{
metadataSuggestionScreenshotsPreviewTimer = null;
const input = document.getElementById('metadata-suggestion-screenshots');
const preview = document.getElementById('metadata-suggestion-screenshots-preview');
if(!input || !preview)return;
const validation = metadataScreenshotInputValidation(input.value);
renderMetadataScreenshotPreview(preview,validation.urls ||[]);
},140);
};
function populateMetadataSuggestionEditor(context,effective){
const modal = document.getElementById('metadata-suggestion-modal');
if(!modal || !context)return false;
const baseline ={};
for(const field of METADATA_SUGGESTION_FIELDS)baseline[field]= metadataSuggestionNormalizeValue(field,effective?.[field]);
context.effective = effective ||{};
modal.__metadataSuggestionBase = baseline;
for(const[field,id]of Object.entries(METADATA_SUGGESTION_FIELD_IDS)){
const input = document.getElementById(id);
if(input)input.value = metadataSuggestionValueForInput(field,baseline[field]);
}
const title = document.getElementById('metadata-suggestion-context-title');
if(title)title.textContent = String(baseline.title || context.name || context.titleId || context.contentId || 'Selected content').trim()|| 'Selected content';
setMetadataSuggestionCoverPreview(baseline.coverUrl || context.resolvedCover || '');
renderMetadataScreenshotPreview(document.getElementById('metadata-suggestion-screenshots-preview'),baseline.screenshots ||[]);
setMetadataSuggestionLoading(false);
updateMetadataSuggestionFormState();
return true;
}
const metadataSuggestionInputValues = new WeakMap();
function collectMetadataSuggestionChanges(){
const modal = document.getElementById('metadata-suggestion-modal');
const baseline = modal && modal.__metadataSuggestionBase && typeof modal.__metadataSuggestionBase === 'object' ? modal.__metadataSuggestionBase:{};
const changes ={};
const changedFields =[];
for(const field of METADATA_SUGGESTION_FIELDS){
const input = document.getElementById(METADATA_SUGGESTION_FIELD_IDS[field]);
const raw = input ? input.value:'';
let cached = input && metadataSuggestionInputValues.get(input);
if(!cached || cached.raw !== raw || cached.field !== field){
cached ={raw,field,value:metadataSuggestionNormalizeValue(field,raw)};
if(input)metadataSuggestionInputValues.set(input,cached);
}
const current = cached.value;
if(metadataSuggestionNormalizedEquals(current,baseline[field]))continue;
changes[field]= Array.isArray(current)? current.slice():current;
changedFields.push(field);
}
return{changes,changedFields,baseData:baseline};
}
function updateMetadataSuggestionFormState(){
const modal = document.getElementById('metadata-suggestion-modal');
if(!modal)return false;
if(modal.classList.contains('is-metadata-loading')){
const send = document.getElementById('metadata-suggestion-send');
if(send)send.disabled = true;
return false;
}
const{changes,changedFields}= collectMetadataSuggestionChanges();
let error = '';
if(changedFields.includes('coverUrl')&& changes.coverUrl && !/^https?:\/\//i.test(changes.coverUrl))error = 'Cover URL must start with http:// or https://.';
if(!error && changedFields.includes('year')&& changes.year && !/^(?:19|20)\d{2}$/.test(changes.year))error = 'Year must be a four-digit year from 1900–2099.';
if(!error && changedFields.includes('score')&& changes.score !== ''){
const score = Number(changes.score);
if(!Number.isFinite(score)|| score < 0 || score > 100)error = 'Score must be between 0 and 100.';
}
if(!error && changedFields.includes('languages')){
const validation = metadataLanguagesInputValidation(document.getElementById('metadata-suggestion-languages')?.value || '');
if(!validation.ok)error = validation.message;
}
if(!error && changedFields.includes('screenshots')){
const validation = metadataScreenshotInputValidation(document.getElementById('metadata-suggestion-screenshots')?.value || '');
if(!validation.ok)error = validation.message;
}
const send = document.getElementById('metadata-suggestion-send');
if(send)send.disabled = modal.dataset.busy === '1' || !changedFields.length || !!error;
if(error)setMetadataSuggestionStatus(error,'fa-triangle-exclamation');
else if(changedFields.length)setMetadataSuggestionStatus(`${changedFields.length} field${changedFields.length === 1 ? '':'s'} changed. Only these changes will be sent.`,'fa-circle-check');
else setMetadataSuggestionStatus('Change at least one field to send a suggestion.','fa-circle-info');
return !error && changedFields.length > 0;
};
function sendMetadataSuggestion(){
const modal = document.getElementById('metadata-suggestion-modal');
const context = modal && modal.__metadataSuggestionContext;
if(!modal || !context || modal.dataset.busy === '1' || !updateMetadataSuggestionFormState())return false;
if(typeof socketChat === 'undefined' || !socketChat || !socketChat.connected){
if(typeof playUiError === 'function')playUiError();
if(typeof showToastNotification === 'function')showToastNotification('Metadata','Connect to the server before sending a correction.');
return false;
}
const collected = collectMetadataSuggestionChanges();
const token=modal.__metadataSuggestionLoadToken;
const session=typeof capturePsnAccountSession==='function'?capturePsnAccountSession():null;
const stillCurrent=()=>modal.__metadataSuggestionLoadToken===token&&modal.__metadataSuggestionContext===context&&(!session||typeof isPsnAccountSessionCurrent!=='function'||isPsnAccountSessionCurrent(session));
setMetadataSuggestionBusy(true);
setMetadataSuggestionStatus('Sending your correction for review…','fa-spinner fa-spin');
socketChat.emit('metadata_suggestion_submit',{
category:context.category,
titleId:context.titleId,
contentId:context.contentId,
name:context.name,
region:context.region,
baseData:collected.baseData,
changes:collected.changes
},response =>{
if(!stillCurrent())return;
setMetadataSuggestionBusy(false);
if(!response || response.success !== true){
if(typeof playUiError === 'function')playUiError();
setMetadataSuggestionStatus(response?.message || 'Could not send the metadata correction.','fa-triangle-exclamation');
return;
}
if(typeof playUiSuccess === 'function')playUiSuccess();
if(typeof showToastNotification === 'function')showToastNotification(response.updated ? 'Suggestion Updated':'Suggestion Sent','Your metadata correction is waiting for administrator review.');
window.closeMetadataSuggestionModal(null,true);
});
return true;
};
window.__psnMetadataSuggestionEditor={populateMetadataSuggestionEditor,scheduleMetadataSuggestionCoverPreview,updateMetadataSuggestionPreview,updateMetadataSuggestionScreenshotsPreview,updateMetadataSuggestionFormState,sendMetadataSuggestion};
})();
