(function(){
let adminMetadataScreenshotsPreviewTimer = null;
async function adminFindMetadataStoreItem(category,titleId,contentId = ''){
const cat = normalizeContentMetadataCategoryClient(category);
let rows = window.psnStoreCache && Array.isArray(window.psnStoreCache[cat])? window.psnStoreCache[cat]:null;
if(!rows && typeof loadStoreCategoryData === 'function'){
try{rows = await loadStoreCategoryData(cat,'low');}catch(error){rows = null;}
}
rows = Array.isArray(rows)? rows:[];
const tid = normalizeContentMetadataTitleIdClient(titleId);
const cid = normalizeContentMetadataContentIdClient(contentId);
if(cid){
const lookup = typeof window.getPsnStoreExactCategoryLookup === 'function' ? window.getPsnStoreExactCategoryLookup(cat):null;
const hit = lookup?.contentMap?.get(String(cid).trim().toUpperCase())?.item || null;
const exact = hit &&(!tid || normalizeContentMetadataTitleIdClient(hit?.id || hit?.titleId)=== tid)
? hit
:(rows.find(item =>(!tid || normalizeContentMetadataTitleIdClient(item?.id || item?.titleId)=== tid)&& normalizeContentMetadataContentIdClient(item?.contentId)=== cid)|| null);
return{category:cat,matches:exact ?[exact]:[]};
}
const matches =[];
if(tid)for(const item of rows)if(normalizeContentMetadataTitleIdClient(item?.id || item?.titleId)=== tid)matches.push(item);
return{category:cat,matches};
}
const ADMIN_METADATA_EDIT_FIELDS = Object.freeze(['title','coverUrl','summary','score','year','director','genres','tags','screenshots','languages']);
function adminMetadataOverrideValueSnapshot(override = null){
return{
title:String(override?.title || '').trim(),
coverUrl:String(override?.coverUrl || '').trim(),
summary:String(override?.summary || '').trim(),
score:override?.score === null || override?.score === undefined || override?.score === '' ? '':String(Math.round(Number(override.score))),
year:String(override?.year || '').trim(),
director:String(override?.director || '').trim(),
genres:adminMetadataNormalizeListInput(Array.isArray(override?.genres)? override.genres.join(', '):'',8),
tags:adminMetadataNormalizeListInput(Array.isArray(override?.tags)? override.tags.join(', '):'',16),
screenshots:Array.isArray(override?.screenshots)? override.screenshots.slice(0,8):null,
languages:Array.isArray(override?.languages)? override.languages.slice(0,24):null
};
}
function adminMetadataEditorValueEquals(field,first,second){
const a = adminMetadataNormalizeEditorValue(field,first);
const b = adminMetadataNormalizeEditorValue(field,second);
if(Array.isArray(a)|| Array.isArray(b))return Array.isArray(a)&& Array.isArray(b)&& a.length === b.length && a.every((value,index)=> value === b[index]);
return a === b;
}
function adminBuildMetadataOverridePayloadForSave(currentPayload){
const payload ={...currentPayload};
const currentKey = getContentMetadataOverrideKeyClient({titleId:payload.titleId,contentId:payload.contentId},payload.category);
if(!currentKey || currentKey !== String(window.__adminMetadataEditorSnapshotKey || ''))return payload;
const effective = window.__adminMetadataEditorInitialEffective ||{};
const existing = window.__adminMetadataEditorInitialOverride ||{};
for(const field of ADMIN_METADATA_EDIT_FIELDS){
const current = adminMetadataNormalizeEditorValue(field,payload[field]);
const initialEffective = adminMetadataNormalizeEditorValue(field,effective[field]);
const initialOverride = adminMetadataNormalizeEditorValue(field,existing[field]);
payload[field]= adminMetadataEditorValueEquals(field,current,initialEffective)? initialOverride:current;
}
if(payload.screenshots === null || payload.screenshots === undefined)delete payload.screenshots;
if(payload.languages === null || payload.languages === undefined)delete payload.languages;
return payload;
}
function adminMetadataOverrideHasValues(values ={}){
return !!(values.title || values.coverUrl || values.summary || values.score !== '' || values.year || values.director ||(values.genres && values.genres.length)||(values.tags && values.tags.length)|| Array.isArray(values.screenshots)|| Array.isArray(values.languages));
}
function adminResetMetadataPreviewCoverFallback(image){
if(!image)return;
['data-psn-store-tried','data-sony-icon-tried','data-github-cover-tried','data-bing-tried','data-cover-source'].forEach(attr => image.removeAttribute(attr));
}
function adminNormalizeMetadataSourceList(value){
const list = Array.isArray(value)? value:(value ?[value]:[]);
const out =[];
for(const raw of list){
const source = String(raw || '').trim();
if(!source || out.includes(source))continue;
out.push(source);
}
return out;
}
function adminMetadataCoverSource(url = '',image = null,override = null){
const src = String(url || image?.currentSrc || image?.src || '').trim();
const manual = String(override?.coverUrl || '').trim();
if(manual && normalizeCoverSrcForCache(src)=== normalizeCoverSrcForCache(manual))return 'Manual';
const explicit = String(image?.getAttribute?.('data-cover-source')|| '').trim().toLowerCase();
if(explicit === 'sony-icon0')return 'Sony ICON0';
if(explicit === 'github')return 'GitHub';
if(explicit === 'webman')return 'webMAN';
if(/\/resources\/database\/(?:covers|avatars|themes)\//i.test(src))return 'Database';
if(/Recently-Played-Games\/master\/np\//i.test(src))return 'Sony ICON0';
if(/(?:image\.api\.playstation\.com|playstation\.net|playstation\.com)/i.test(src))return 'PS Store';
if(/^https:\/\/images\.launchbox-app\.com\//i.test(src))return 'LaunchBox';
if(/^https:\/\/cdn\d*\.steamgriddb\.com\//i.test(src))return 'SteamGridDB';
if(/^https:\/\/raw\.githubusercontent\.com\/libretro-thumbnails\//i.test(src))return 'Libretro';
if(/^https:\/\/art\.gametdb\.com\//i.test(src))return 'GameTDB';
if(/tse\d*\.mm\.bing\.net/i.test(src))return 'Bing';
if(/(?:githubusercontent\.com|github\.com)/i.test(src))return 'GitHub';
if(/NOCOVER00\.JPG/i.test(src))return 'Fallback';
return /^https?:\/\//i.test(src)? 'External':'';
}
function adminBuildMetadataFieldSourceProfile(item = null,override = null,effective = null,image = null){
const tracked = effective?.__providerSources && typeof effective.__providerSources === 'object' ? effective.__providerSources:{};
const fromTracked = key => adminNormalizeMetadataSourceList(tracked[key]);
const sourceOrAuto = values =>{
const list = adminNormalizeMetadataSourceList(values);
return list.length ? list:['Auto'];
};
const itemHasTitle = !!String(item?.__metadataBaseCleanName || item?.cleanName || item?.title || item?.name || item?.rawName || '').trim();
const itemHasSummary = !!String(item?.summary || item?.description || item?.long_desc || item?.short_desc || '').trim();
const itemHasScore =(item?.score !== undefined && item?.score !== null && String(item.score).trim()!== '')||(item?.metacritic !== undefined && item?.metacritic !== null && String(item.metacritic).trim()!== '');
const itemHasYear = !!String(item?.year || item?.released || item?.releaseDate || item?.date || '').trim();
const itemHasDirector = !!String(item?.director || '').trim();
const itemHasGenres = Array.isArray(item?.genres)&& item.genres.length > 0;
const itemHasTags = Array.isArray(item?.tags)&& item.tags.length > 0;
const itemHasScreenshots = Array.isArray(item?.screenshots)&& item.screenshots.length > 0;
const coverUrl = String(effective?.coverUrl || image?.currentSrc || image?.src || '').trim();
const coverSource = String(override?.coverUrl || '').trim()? 'Manual':adminMetadataCoverSource(coverUrl,image,override);
return{
title:sourceOrAuto(String(override?.title || '').trim()? 'Manual':(itemHasTitle ? 'Database':'')),
coverUrl:sourceOrAuto(coverSource),
summary:sourceOrAuto(String(override?.summary || '').trim()? 'Manual':(fromTracked('summary').length ? fromTracked('summary'):(itemHasSummary ? 'Database':''))),
score:sourceOrAuto((override?.score !== null && override?.score !== undefined)? 'Manual':(fromTracked('score').length ? fromTracked('score'):(itemHasScore ? 'Database':''))),
year:sourceOrAuto(String(override?.year || '').trim()? 'Manual':(fromTracked('year').length ? fromTracked('year'):(itemHasYear ? 'Database':''))),
director:sourceOrAuto(String(override?.director || '').trim()? 'Manual':(itemHasDirector ? 'Database':'')),
genres:sourceOrAuto((Array.isArray(override?.genres)&& override.genres.length)? 'Manual':(fromTracked('genres').length ? fromTracked('genres'):(itemHasGenres ? 'Database':''))),
tags:sourceOrAuto((Array.isArray(override?.tags)&& override.tags.length)? 'Manual':(fromTracked('tags').length ? fromTracked('tags'):(itemHasTags ? 'Database':''))),
screenshots:sourceOrAuto(Array.isArray(override?.screenshots)? 'Manual':(fromTracked('screenshots').length ? fromTracked('screenshots'):(itemHasScreenshots ? 'Database':''))),
languages:sourceOrAuto(Array.isArray(override?.languages)? 'Manual':((effective?.languages ||[]).length ? 'GameDB':''))
};
}
const ADMIN_METADATA_SOURCE_PILL_DOM = Object.freeze({title:'title',coverUrl:'cover',summary:'summary',score:'score',year:'year',director:'director',genres:'genres',tags:'tags',screenshots:'screenshots',languages:'languages'});
const ADMIN_METADATA_FIELD_INPUT_MAP = Object.freeze({title:'admin-metadata-title',coverUrl:'admin-metadata-cover',summary:'admin-metadata-summary',score:'admin-metadata-score',year:'admin-metadata-year',director:'admin-metadata-director',genres:'admin-metadata-genres',tags:'admin-metadata-tags',screenshots:'admin-metadata-screenshots',languages:'admin-metadata-languages'});
function adminSetMetadataFieldSourcePill(field,sources =[],visible = true){
const dom = ADMIN_METADATA_SOURCE_PILL_DOM[field];
if(!dom)return;
const pill = document.getElementById(`admin-metadata-${dom}-source-pill`);
const name = document.getElementById(`admin-metadata-${dom}-source-name`);
if(!pill || !name)return;
const values = adminNormalizeMetadataSourceList(sources);
const providerText = values.length ? values.join(' + '):'Auto';
const hidden = visible !== true;
if(pill.hidden !== hidden)pill.hidden = hidden;
if(pill.classList.contains('is-loading'))pill.classList.remove('is-loading');
const manual = values.some(value => String(value).toLowerCase()=== 'manual');
const auto = !values.length ||(values.length === 1 && String(values[0]).toLowerCase()=== 'auto');
if(pill.classList.contains('is-manual')!== manual)pill.classList.toggle('is-manual',manual);
if(pill.classList.contains('is-auto')!== auto)pill.classList.toggle('is-auto',auto);
if(name.textContent !== providerText)name.textContent = providerText;
const title = `${field === 'coverUrl' ? 'Cover':field.charAt(0).toUpperCase()+ field.slice(1)} source: ${providerText}`;
if(pill.title !== title)pill.title = title;
}
function adminRenderMetadataFieldSourcePills(item = null,override = null,effective = null,image = null){
const hasLoadedItem = !!String(window.__adminMetadataEditorSnapshotKey || '');
if(!hasLoadedItem && !item && !override && !effective){
Object.keys(ADMIN_METADATA_SOURCE_PILL_DOM).forEach(field => adminSetMetadataFieldSourcePill(field,[],false));
return;
}
const profile = adminBuildMetadataFieldSourceProfile(item,override,effective,image || document.getElementById('admin-metadata-cover-preview'));
const preview = window.__adminMetadataFieldSourcePreview && typeof window.__adminMetadataFieldSourcePreview === 'object' ? window.__adminMetadataFieldSourcePreview:{};
for(const field of Object.keys(ADMIN_METADATA_SOURCE_PILL_DOM)){
const source = Object.prototype.hasOwnProperty.call(preview,field)? preview[field]:profile[field];
adminSetMetadataFieldSourcePill(field,source,true);
}
}
function adminSetMetadataFieldSourcesLoading(active){
const enabled = active === true;
for(const dom of Object.values(ADMIN_METADATA_SOURCE_PILL_DOM)){
const pill = document.getElementById(`admin-metadata-${dom}-source-pill`);
if(!pill)continue;
pill.classList.toggle('is-loading',enabled);
if(enabled)pill.hidden = false;
}
}
function adminReadMetadataEditorFieldValue(field){
const id = ADMIN_METADATA_FIELD_INPUT_MAP[field];
const input = id ? document.getElementById(id):null;
if(!input)return '';
if(field === 'genres')return adminMetadataNormalizeListInput(input.value,8);
if(field === 'tags')return adminMetadataNormalizeListInput(input.value,16);
if(field === 'languages')return normalizeContentMetadataLanguagesClient(input.value);
if(field === 'screenshots')return normalizeContentMetadataScreenshotUrlsClient(input.value || '',8);
return String(input.value || '').trim();
}
function adminMetadataFieldEdited(field){
if(window.__adminMetadataEditorLoading === true || !ADMIN_METADATA_FIELD_INPUT_MAP[field])return;
const initial = window.__adminMetadataEditorInitialEffective ||{};
const currentValue = adminMetadataNormalizeEditorValue(field,adminReadMetadataEditorFieldValue(field));
const initialValue = adminMetadataNormalizeEditorValue(field,initial[field]);
if(!window.__adminMetadataFieldSourcePreview || typeof window.__adminMetadataFieldSourcePreview !== 'object')window.__adminMetadataFieldSourcePreview ={};
if(adminMetadataEditorValueEquals(field,currentValue,initialValue))delete window.__adminMetadataFieldSourcePreview[field];
else window.__adminMetadataFieldSourcePreview[field]=['Manual'];
adminRenderMetadataFieldSourcePills(window.__adminMetadataEditorItem || null,window.__adminMetadataEditorInitialOverride || null,initial,document.getElementById('admin-metadata-cover-preview'));
};
function adminMetadataPreviewCoverLoaded(image){
if(!image)return;
if(typeof window.markCoverLoaded === 'function')window.markCoverLoaded(image);
const src = String(image.currentSrc || image.src || '').trim();
if(src)window.__adminMetadataEditorResolvedCover = src;
adminRenderMetadataFieldSourcePills(window.__adminMetadataEditorItem || null,window.__adminMetadataEditorInitialOverride || null,window.__adminMetadataEditorInitialEffective || null,image);
};
function adminMetadataPreviewCoverError(image){
if(!image)return;
window.__adminMetadataEditorResolvedCover = '';
if(typeof window.handleCoverError === 'function'){
window.handleCoverError(image,image.getAttribute('data-cover-category')|| 'games');
return;
}
image.onerror = null;
image.src = 'https://raw.githubusercontent.com/PS3-Pro/PSN-Content/master/resources/database/covers/uncompressed/NOCOVER00.JPG';
};
function adminUpdateMetadataScreenshotsPreview(){
clearTimeout(adminMetadataScreenshotsPreviewTimer);
adminMetadataScreenshotsPreviewTimer = setTimeout(()=>{
adminMetadataScreenshotsPreviewTimer = null;
const input = document.getElementById('admin-metadata-screenshots');
const preview = document.getElementById('admin-metadata-screenshots-preview');
if(!input || !preview)return;
const validation = metadataScreenshotInputValidation(input.value);
renderMetadataScreenshotPreview(preview,validation.urls ||[]);
},140);
};
function adminUpdateMetadataPreview(item = null,category = '',override = null,resolvedCover = ''){
const image = document.getElementById('admin-metadata-cover-preview');
const titleEl = document.getElementById('admin-metadata-preview-title');
const metaEl = document.getElementById('admin-metadata-preview-meta');
const cat = normalizeContentMetadataCategoryClient(category || override?.category || item?.category || 'games');
const titleId = normalizeContentMetadataTitleIdClient(item?.id || item?.titleId || override?.titleId || '');
const contentId = normalizeContentMetadataContentIdClient(item?.contentId || override?.contentId || '');
const previewKey = getContentMetadataOverrideKeyClient({titleId,contentId},cat);
const effectiveTitle = String(override?.title || item?.__metadataBaseCleanName || item?.cleanName || item?.title || item?.name || 'No item loaded');
if(titleEl)titleEl.textContent = effectiveTitle;
titleEl?.classList.toggle('is-openable',!!(titleId || contentId));
if(image){
image.onload =()=> adminMetadataPreviewCoverLoaded(image);
image.onerror =()=> adminMetadataPreviewCoverError(image);
const directCover = item && typeof getItemCover === 'function' ? getItemCover(item,cat):'';
const coverKey = typeof window.getStoreCardCoverKey === 'function' ? window.getStoreCardCoverKey(cat,titleId,contentId):'';
const cachedCover = coverKey && typeof window.getCachedCardCoverSrc === 'function' ? window.getCachedCardCoverSrc(coverKey,cat,''):'';
const primaryCover = String(override?.coverUrl || resolvedCover || cachedCover || directCover || 'https://raw.githubusercontent.com/PS3-Pro/PSN-Content/master/resources/database/covers/uncompressed/NOCOVER00.JPG').trim();
const previewIdentity = `${previewKey}|${primaryCover}`;
if(image.dataset.metadataPreviewIdentity !== previewIdentity){
adminResetMetadataPreviewCoverFallback(image);
image.dataset.metadataPreviewIdentity = previewIdentity;
}
image.setAttribute('data-cover-key',coverKey || '');
image.setAttribute('data-cover-category',cat);
image.setAttribute('data-name',effectiveTitle);
image.setAttribute('data-console',item?.cTag || 'PS3');
image.setAttribute('data-title-id',titleId);
image.setAttribute('data-content-id',contentId);
image.setAttribute('data-region',item?.region || override?.region || '');
image.setAttribute('data-github-cover',item && typeof getGithubItemCover === 'function' ? getGithubItemCover(item,cat):'');
const current = String(image.currentSrc || image.getAttribute('src')|| '').trim();
if(current !== primaryCover)image.src = primaryCover;
}
if(metaEl){
const hasIdentity = !!(item || override || titleId || contentId);
const identityText = hasIdentity ? adminMetadataIdentityText(cat,titleId,contentId):'';
metaEl.textContent = identityText || 'Load an item to preview its effective metadata.';
}
}
const ADMIN_METADATA_VALUE_INPUT_IDS = Object.freeze(['admin-metadata-title','admin-metadata-cover','admin-metadata-summary','admin-metadata-score','admin-metadata-year','admin-metadata-director','admin-metadata-genres','admin-metadata-tags','admin-metadata-screenshots','admin-metadata-languages']);
function adminSetMetadataEditorLoading(loading,message = 'Loading current metadata…'){
const active = loading === true;
window.__adminMetadataEditorLoading = active;
const editor = document.querySelector('.admin-metadata-editor');
const preview = document.getElementById('admin-metadata-preview');
if(editor){editor.classList.toggle('is-metadata-loading',active);editor.setAttribute('aria-busy',active ? 'true':'false');}
if(preview)preview.classList.toggle('is-metadata-loading',active);
adminSetMetadataFieldSourcesLoading(active);
ADMIN_METADATA_VALUE_INPUT_IDS.forEach(id =>{const el = document.getElementById(id);if(el)el.disabled = active;});
const save = document.querySelector('.admin-metadata-actions .admin-action-btn.primary');
if(save)save.disabled = active;
if(active)adminSetMetadataEditorStatus(adminEscapeHtml(message),'fa-spinner fa-spin');
}
function adminMetadataSummaryBaseCandidate(item = null,source = 'Database'){
const text = String(item?.summary || item?.description || item?.long_desc || item?.short_desc || '').trim();
return text ?{source,text}:null;
}
function adminNormalizeSummaryCandidateList(list =[]){
const out =[];
for(const entry of(Array.isArray(list)? list:[])){
const source = String(entry?.source || '').trim();
const text = String(entry?.text || '').trim();
if(!source || !text || /^No description available\.?$/i.test(text))continue;
if(out.some(item => item.source === source || item.text === text))continue;
out.push({source,text});
}
return out;
}
function adminSetMetadataSummarySourcePill(source = ''){
adminSetMetadataFieldSourcePill('summary',source ?[source]:[],!!source);
}
function adminMetadataSummaryEdited(){
const state=window.__adminMetadataSummarySourceState;
if(state?.loading){adminResetMetadataSummarySourceState(state.key);adminSetMetadataSummarySourceButton(true,false);}
adminMetadataFieldEdited('summary');
};
function adminResetMetadataSummarySourceState(key = ''){
window.__adminMetadataSummarySourceState ={key:String(key || ''),loaded:false,loading:false,candidates:[],index:-1};
if(window.__adminMetadataFieldSourcePreview && typeof window.__adminMetadataFieldSourcePreview === 'object')delete window.__adminMetadataFieldSourcePreview.summary;
adminSetMetadataSummarySourcePill('');
const button = document.getElementById('admin-metadata-summary-next-source');
if(button){
button.classList.remove('is-loading');
const icon = button.querySelector('i');if(icon)icon.className = 'fas fa-forward-step';
const label = button.querySelector('span');if(label)label.textContent = 'Next Source';
button.title = 'Preview the next available Summary provider';
}
}
function adminSetMetadataSummarySourceButton(enabled,loading = false,title = ''){
const button = document.getElementById('admin-metadata-summary-next-source');
if(!button)return;
button.disabled = !enabled || loading;
button.classList.toggle('is-loading',loading);
const icon = button.querySelector('i');if(icon)icon.className = loading ? 'fas fa-spinner':'fas fa-forward-step';
const label = button.querySelector('span');if(label)label.textContent = loading ? 'Loading Sources':'Next Source';
button.title = title ||(loading ? 'Loading alternative Summary providers…':'Preview the next available Summary provider');
}
async function adminMetadataNextSummarySource(){
if(!adminGuard()|| window.__adminMetadataEditorLoading === true)return;
const item = window.__adminMetadataEditorItem || null;
const category = normalizeContentMetadataCategoryClient(window.__adminMetadataEditorCategory || document.getElementById('admin-metadata-category')?.value || 'games');
const titleId = normalizeContentMetadataTitleIdClient(item?.id || item?.titleId || document.getElementById('admin-metadata-title-id')?.value || '');
const contentId = normalizeContentMetadataContentIdClient(item?.contentId || document.getElementById('admin-metadata-content-id')?.value || '');
const key = getContentMetadataOverrideKeyClient({titleId,contentId},category);
const textarea = document.getElementById('admin-metadata-summary');
if(!textarea || category !== 'games' || !titleId || !item)return;
let state = window.__adminMetadataSummarySourceState;
if(!state || state.key !== key){adminResetMetadataSummarySourceState(key);state = window.__adminMetadataSummarySourceState;}
if(state.loading)return;
const session=typeof capturePsnAccountSession==='function'?capturePsnAccountSession():null;
const loadToken=window.__adminMetadataEditorLoadToken;
const stillCurrent=()=>window.__adminMetadataSummarySourceState===state&&window.__adminMetadataEditorLoadToken===loadToken&&adminMetadataEditorSessionCurrent(session);
if(!state.loaded){
state.loading = true;
adminSetMetadataSummarySourceButton(true,true);
try{
const override = window.getContentMetadataOverride ? window.getContentMetadataOverride(key):null;
const candidates =[];
const manual = String(override?.summary || '').trim();
if(manual)candidates.push({source:'Manual',text:manual});
const database = adminMetadataSummaryBaseCandidate(item);
if(database)candidates.push(database);
const gameName = String(item?.__metadataBaseCleanName || item?.cleanName || item?.title || item?.name || override?.title || titleId).trim();
const region = String(item?.region || override?.region || '').trim();
const lookupRoot = adminCreateMetadataLookupRoot(category,titleId,contentId,gameName);
await window.fetchGameSummary(gameName,titleId,contentId,region,{prepared:true,modalRoot:lookupRoot,trackSources:true,collectSummaryCandidates:true});
if(!stillCurrent())return;
if(Array.isArray(lookupRoot.__metadataSummaryCandidates))candidates.push(...lookupRoot.__metadataSummaryCandidates);
if(typeof window.__psnGetScraperSummary === 'function'){
const consoleTag = typeof window.getSafeConsoleTagForItem === 'function'
? window.getSafeConsoleTagForItem(item,category)
:String(item?.cTag || item?.console || 'ps3');
const scraperText = await window.__psnGetScraperSummary(gameName,consoleTag,titleId).catch(()=> '');
if(!stillCurrent())return;
if(scraperText)candidates.push({source:'ScreenScraper',text:scraperText});
}
state.candidates = adminNormalizeSummaryCandidateList(candidates);
state.loaded = true;
const currentText = String(textarea.value || '').trim();
const currentSource = String(window.__adminMetadataEditorInitialEffective?.__providerSources?.summary?.[0]|| '').trim();
state.index = currentSource ? state.candidates.findIndex(entry => entry.source === currentSource):-1;
if(state.index < 0)state.index = state.candidates.findIndex(entry => entry.text === currentText);
}catch(error){
if(!stillCurrent())return;
console.warn('[Admin Metadata] Could not load Summary source alternatives:',error);
if(typeof playUiError === 'function')playUiError();
if(typeof showToastNotification === 'function')showToastNotification('Metadata Sources','Could not load alternative Summary sources.');
return;
}finally{
state.loading = false;
if(window.__adminMetadataSummarySourceState===state&&window.__adminMetadataEditorLoadToken===loadToken)adminSetMetadataSummarySourceButton(true,false);
}
}
if(!stillCurrent())return;
if(!state.candidates.length){
if(typeof playUiError === 'function')playUiError();
if(typeof showToastNotification === 'function')showToastNotification('Metadata Sources','No alternative Summary source was found.');
return;
}
if(state.candidates.length === 1 && state.candidates[0].text === String(textarea.value || '').trim()){
if(typeof showToastNotification === 'function')showToastNotification('Metadata Sources',`Only ${state.candidates[0].source} returned a Summary.`);
return;
}
const nextIndex =(Number(state.index)+ 1 + state.candidates.length)% state.candidates.length;
const candidate = state.candidates[nextIndex];
state.index = nextIndex;
textarea.value = candidate.text;
if(!window.__adminMetadataFieldSourcePreview || typeof window.__adminMetadataFieldSourcePreview !== 'object')window.__adminMetadataFieldSourcePreview ={};
window.__adminMetadataFieldSourcePreview.summary =[candidate.source];
adminSetMetadataSummarySourcePill(candidate.source);
const effective = window.__adminMetadataEditorInitialEffective || null;
adminRenderMetadataFieldSourcePills(item,window.__adminMetadataEditorInitialOverride || null,effective,document.getElementById('admin-metadata-cover-preview'));
adminSetMetadataSummarySourceButton(true,false,`Showing ${candidate.source} • ${nextIndex + 1}/${state.candidates.length} • Click for next source`);
if(typeof playUiArrow === 'function')playUiArrow();
};
function adminPopulateMetadataEditor(item,category,override = null,resolvedCover = '',effectiveMetadata = null){
const cat = normalizeContentMetadataCategoryClient(category || override?.category || item?.category || 'games');
const titleId = normalizeContentMetadataTitleIdClient(item?.id || item?.titleId || override?.titleId || '');
const contentId = normalizeContentMetadataContentIdClient(item?.contentId || override?.contentId || '');
const key = getContentMetadataOverrideKeyClient({titleId,contentId},cat);
const previousKey = String(window.__adminMetadataEditorPreviewKey || '');
const carriedResolvedCover = previousKey === key ? String(window.__adminMetadataEditorResolvedCover || ''):'';
window.__adminMetadataEditorPreviewKey = key;
window.__adminMetadataEditorResolvedCover = String(resolvedCover || carriedResolvedCover || '');
const effective = adminBuildEffectiveMetadataValues(item,cat,override,window.__adminMetadataEditorResolvedCover,effectiveMetadata);
const initialOverride = adminMetadataOverrideValueSnapshot(override);
window.__adminMetadataEditorSnapshotKey = key;
window.__adminMetadataEditorInitialEffective = effective;
window.__adminMetadataEditorInitialOverride = initialOverride;
window.__adminMetadataFieldSourcePreview ={};
adminResetMetadataSummarySourceState(key);
adminSetMetadataSummarySourceButton(cat === 'games' && !!titleId,false);
const setValue =(id,value)=>{const el = document.getElementById(id);if(el)el.value = value ?? '';};
setValue('admin-metadata-category',cat);setValue('admin-metadata-title-id',titleId);setValue('admin-metadata-content-id',contentId);
setValue('admin-metadata-title',effective.title);setValue('admin-metadata-cover',effective.coverUrl);setValue('admin-metadata-summary',effective.summary);
setValue('admin-metadata-score',effective.score);setValue('admin-metadata-year',effective.year);setValue('admin-metadata-director',effective.director);
setValue('admin-metadata-genres',effective.genres.join(', '));setValue('admin-metadata-tags',effective.tags.join(', '));setValue('admin-metadata-languages',(effective.languages ||[]).join(', '));setValue('admin-metadata-screenshots',Array.isArray(effective.screenshots)? effective.screenshots.join('\n'):'');
renderMetadataScreenshotPreview(document.getElementById('admin-metadata-screenshots-preview'),effective.screenshots ||[]);
const status = document.getElementById('admin-metadata-editor-status');
if(status)status.dataset.metadataKey = key;
const originalTitle = String(item?.__metadataBaseCleanName || item?.cleanName || item?.title || item?.name || override?.title || titleId || contentId || 'Store content');
const editorNote = override?.updatedBy ? ` Last edited by <strong data-no-translate="true" translate="no">${adminEscapeHtml(override.updatedBy)}</strong>.`:'';
adminSetMetadataEditorStatus(`<button type="button" class="admin-metadata-open-item" data-no-translate="true" translate="no" title="Open item" onclick="event.stopPropagation(); adminOpenEditorItem(this)">${adminEscapeHtml(originalTitle)}</button><br><span data-no-translate="true" translate="no">${adminEscapeHtml(adminMetadataIdentityText(cat,titleId,contentId))}</span><span class="admin-metadata-status-note">${override ? 'Editing the active server override.':'Current effective metadata is loaded.'}${editorNote} Only values you change become new overrides.</span>`,override ? 'fa-pen':'fa-circle-info');
const removeBtn = document.getElementById('admin-metadata-remove-current');
if(removeBtn)removeBtn.style.display = override ? '':'none';
window.__adminMetadataEditorItem = item || null;
window.__adminMetadataEditorCategory = cat;
adminUpdateMetadataPreview(item,cat,override,window.__adminMetadataEditorResolvedCover);
adminRenderMetadataFieldSourcePills(item,override,effective,document.getElementById('admin-metadata-cover-preview'));
}
async function adminLoadMetadataOverride(options ={}){
if(!adminGuard())return null;
const loadToken = `${Date.now()}:${Math.random().toString(36).slice(2,8)}`;
window.__adminMetadataEditorLoadToken = loadToken;
const session=typeof capturePsnAccountSession==='function'?capturePsnAccountSession():null;
const stillCurrent=()=>window.__adminMetadataEditorLoadToken===loadToken&&adminMetadataEditorSessionCurrent(session);
window.__adminMetadataSummarySourceState=null;
const category = normalizeContentMetadataCategoryClient(document.getElementById('admin-metadata-category')?.value || options.category || 'games');
const titleId = normalizeContentMetadataTitleIdClient(document.getElementById('admin-metadata-title-id')?.value || options.titleId || '');
let contentId = normalizeContentMetadataContentIdClient(document.getElementById('admin-metadata-content-id')?.value || options.contentId || '');
if(!titleId && !contentId){window.__adminMetadataEditorLoadToken = '';adminSetMetadataEditorLoading(false);if(typeof playUiError === 'function')playUiError();adminSetMetadataEditorStatus('Enter a Title ID or Content ID first.','fa-triangle-exclamation');return null;}
adminSetMetadataEditorLoading(true,'Loading Store item and provider metadata…');
try{
let item = options.item && typeof options.item === 'object' ? options.item:null;
const found = item ?{category,matches:[item]}:await adminFindMetadataStoreItem(category,titleId,contentId);
if(!stillCurrent())return null;
if(!item)item = found.matches[0]|| null;
if(!contentId && found.matches.length > 1){
const sameOverrides =[];
for(const entry of(window.__contentMetadataOverridesMap instanceof Map ? window.__contentMetadataOverridesMap.values():[])){
if(entry.category !== category || entry.titleId !== titleId)continue;
sameOverrides.push(entry);
if(sameOverrides.length > 1)break;
}
if(sameOverrides.length === 1)contentId = sameOverrides[0].contentId || '';
else{if(typeof playUiError === 'function')playUiError();adminSetMetadataEditorStatus(`This Title ID has ${found.matches.length} entries. Enter the Content ID so the correction targets only one item.`,'fa-triangle-exclamation');return null;}
item = found.matches.find(row => normalizeContentMetadataContentIdClient(row?.contentId)=== contentId)|| item;
}
if(item && !contentId)contentId = normalizeContentMetadataContentIdClient(item.contentId || '');
const key = getContentMetadataOverrideKeyClient({titleId:item?.id || item?.titleId || titleId,contentId},category);
const override = window.getContentMetadataOverride ? window.getContentMetadataOverride(key):null;
if(!item && !override){if(typeof playUiError === 'function')playUiError();adminSetMetadataEditorStatus('No matching Store item was found in this category.','fa-triangle-exclamation');return null;}
const directCover = item && typeof getItemCover === 'function' ? String(getItemCover(item,category)|| '').trim():'';
const resolvedCover = String(options.resolvedCover || directCover || '').trim();
const effectiveMetadata = await adminResolveMetadataEditorEffective(item,category,override,resolvedCover,options.effectiveMetadata || null);
if(!stillCurrent())return null;
adminPopulateMetadataEditor(item,category,override,resolvedCover,effectiveMetadata);
return{item,category,override,key};
}finally{
if(window.__adminMetadataEditorLoadToken===loadToken)adminSetMetadataEditorLoading(false);
}
};
function adminClearMetadataEditor(){
window.__adminMetadataEditorLoadToken = '';
window.__adminMetadataPendingOpen = null;
window.__adminMetadataEditorOpenToken = Number(window.__adminMetadataEditorOpenToken || 0)+ 1;
adminSetMetadataEditorLoading(false);
const category = document.getElementById('admin-metadata-category');if(category)category.value = 'games';
['admin-metadata-title-id','admin-metadata-content-id','admin-metadata-title','admin-metadata-cover','admin-metadata-summary','admin-metadata-score','admin-metadata-year','admin-metadata-director','admin-metadata-genres','admin-metadata-tags','admin-metadata-screenshots','admin-metadata-languages'].forEach(id =>{const el = document.getElementById(id);if(el)el.value = '';});
clearTimeout(adminMetadataScreenshotsPreviewTimer);adminMetadataScreenshotsPreviewTimer = null;
const screenshotsPreview = document.getElementById('admin-metadata-screenshots-preview');if(screenshotsPreview)renderMetadataScreenshotPreview(screenshotsPreview,[]);
const status = document.getElementById('admin-metadata-editor-status');if(status)status.dataset.metadataKey = '';
const removeBtn = document.getElementById('admin-metadata-remove-current');if(removeBtn)removeBtn.style.display = 'none';
window.__adminMetadataEditorItem = null;window.__adminMetadataEditorCategory = '';window.__adminMetadataEditorPreviewKey = '';window.__adminMetadataEditorResolvedCover = '';window.__adminMetadataEditorSnapshotKey = '';window.__adminMetadataEditorInitialEffective = null;window.__adminMetadataEditorInitialOverride = null;window.__adminMetadataFieldSourcePreview ={};
adminResetMetadataSummarySourceState();adminSetMetadataSummarySourceButton(false,false);
adminSetMetadataEditorStatus('Choose a Store item to create a correction. The original TSV/database is never modified.');
adminUpdateMetadataPreview();
adminRenderMetadataFieldSourcePills();
};
function adminCollectMetadataOverridePayload(){
const get = id => String(document.getElementById(id)?.value || '').trim();
const category = normalizeContentMetadataCategoryClient(get('admin-metadata-category')|| window.__adminMetadataEditorCategory || 'games');
const titleId = normalizeContentMetadataTitleIdClient(get('admin-metadata-title-id'));
const contentId = normalizeContentMetadataContentIdClient(get('admin-metadata-content-id'));
return{category,titleId,contentId,title:get('admin-metadata-title'),coverUrl:get('admin-metadata-cover'),summary:get('admin-metadata-summary'),score:get('admin-metadata-score'),year:get('admin-metadata-year'),director:get('admin-metadata-director'),genres:adminMetadataNormalizeListInput(get('admin-metadata-genres'),8),tags:adminMetadataNormalizeListInput(get('admin-metadata-tags'),16),languages:normalizeContentMetadataLanguagesClient(get('admin-metadata-languages')),screenshots:normalizeContentMetadataScreenshotUrlsClient(document.getElementById('admin-metadata-screenshots')?.value || '',8)};
}
async function adminSaveMetadataOverride(){
if(!adminGuard())return;
if(window.__adminMetadataEditorLoading === true)return;
if(typeof socketChat === 'undefined' || !socketChat || !socketChat.connected){if(typeof playUiError === 'function')playUiError();if(typeof showToastNotification === 'function')showToastNotification('Metadata Corrections','Connect to the server before saving.');return;}
let payload = adminCollectMetadataOverridePayload();
if(!payload.titleId && !payload.contentId){const loaded = await adminLoadMetadataOverride();if(!loaded)return;payload = adminCollectMetadataOverridePayload();}
payload = adminBuildMetadataOverridePayloadForSave(payload);
if(payload.coverUrl && !/^https?:\/\//i.test(payload.coverUrl)){if(typeof playUiError === 'function')playUiError();adminSetMetadataEditorStatus('Cover URL must start with http:// or https://.','fa-triangle-exclamation');return;}
if(payload.year && !/^(?:19|20)\d{2}$/.test(payload.year)){if(typeof playUiError === 'function')playUiError();adminSetMetadataEditorStatus('Year must be a four-digit year from 1900–2099.','fa-triangle-exclamation');return;}
const languagesValidation = metadataLanguagesInputValidation(document.getElementById('admin-metadata-languages')?.value || '');
if(!languagesValidation.ok){if(typeof playUiError === 'function')playUiError();adminSetMetadataEditorStatus(languagesValidation.message,'fa-triangle-exclamation');return;}
const screenshotsValidation = metadataScreenshotInputValidation(document.getElementById('admin-metadata-screenshots')?.value || '');
if(!screenshotsValidation.ok){if(typeof playUiError === 'function')playUiError();adminSetMetadataEditorStatus(adminEscapeHtml(screenshotsValidation.message),'fa-triangle-exclamation');return;}
const hasValue = adminMetadataOverrideHasValues(payload);
if(!hasValue){
const hadOverride = adminMetadataOverrideHasValues(window.__adminMetadataEditorInitialOverride ||{});
if(hadOverride){if(typeof playUiError === 'function')playUiError();adminSetMetadataEditorStatus('All correction fields are empty. Use Remove Override to restore the original/provider metadata.','fa-triangle-exclamation');}
else adminSetMetadataEditorStatus('No changes to save.','fa-circle-check');
return;
}
const session=typeof capturePsnAccountSession==='function'?capturePsnAccountSession():null;
const saveToken=window.__adminMetadataEditorLoadToken;
const saveOpenToken=window.__adminMetadataEditorOpenToken;
const saveSignature=adminMetadataEditorFormSignature();
const stillEditor=()=>adminMetadataEditorSessionCurrent(session)&&window.__adminMetadataEditorLoadToken===saveToken&&window.__adminMetadataEditorOpenToken===saveOpenToken&&adminMetadataEditorFormSignature()===saveSignature;
adminSetMetadataEditorStatus('Saving correction…','fa-spinner fa-spin');
socketChat.emit('admin_upsert_content_metadata_override',payload,response =>{
if(session&&typeof isPsnAccountSessionCurrent==='function'&&!isPsnAccountSessionCurrent(session))return;
if(!response || response.success !== true || !response.override){if(!stillEditor())return;if(typeof playUiError === 'function')playUiError();adminSetMetadataEditorStatus(adminEscapeHtml(response?.message || 'Could not save the correction.'),'fa-triangle-exclamation');return;}
const alreadySynced = typeof window.isContentMetadataOverridesSyncCurrent === 'function' && window.isContentMetadataOverridesSyncCurrent(response);
const responseKey = String(response.override.metadataKey || '').trim();
let localMatchesResponse = false;
if(alreadySynced && response.unchanged && responseKey && window.__contentMetadataOverridesMap instanceof Map){
const localEntry = window.__contentMetadataOverridesMap.get(responseKey)|| null;
const responseEntry = typeof normalizeContentMetadataOverrideClient === 'function' ? normalizeContentMetadataOverrideClient(response.override):null;
localMatchesResponse = !!(localEntry && responseEntry && contentMetadataOverrideEntryEquals(localEntry,responseEntry));
}
if((!alreadySynced ||(response.unchanged && !localMatchesResponse))&& typeof window.applyContentMetadataOverrideDelta === 'function'){
window.applyContentMetadataOverrideDelta({action:'upsert',metadataKey:responseKey,override:response.override});
}
if(typeof window.updateContentMetadataOverridesSyncMeta === 'function')window.updateContentMetadataOverridesSyncMeta(response);
if(!stillEditor())return;
if(response.unchanged){
const item = window.__adminMetadataEditorItem || getLoadedMetadataStoreItemByKey(response.override.metadataKey)?.item || null;
const effective = window.__adminMetadataEditorInitialEffective || null;
adminPopulateMetadataEditor(item,response.override.category,response.override,window.__adminMetadataEditorResolvedCover || '',effective);
adminSetMetadataEditorStatus('No changes to save.','fa-circle-check');
return;
}
adminClearMetadataEditor();
if(typeof playUiSuccess === 'function')playUiSuccess();
if(typeof showToastNotification === 'function')showToastNotification('Metadata Corrections','Correction saved and synced to connected users.');
});
};

window.__psnAdminMetadataEditor={adminMetadataFieldEdited,adminMetadataPreviewCoverLoaded,adminMetadataPreviewCoverError,adminUpdateMetadataScreenshotsPreview,adminMetadataSummaryEdited,adminMetadataNextSummarySource,adminLoadMetadataOverride,adminClearMetadataEditor,adminSaveMetadataOverride};
})();
