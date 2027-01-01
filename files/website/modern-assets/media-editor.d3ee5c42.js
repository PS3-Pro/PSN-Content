(function(){
let currentRotation = 0;
let mediaCropOriginalImageData = null;
let mediaCropWorkingImageData = null;
let mediaCropRotating = false;
let mediaEditorLockedModalSize = null;
let mediaEditorCropPreviewSlot = null;
let currentPreviewFile = null;
let currentPreviewFileName = "image.png";
let editorUndoHistory =[];
let mediaEditorSessionToken = 0;
const mediaEditorObjectUrls = new Set();
function createMediaEditorObjectUrl(file){
const url = URL.createObjectURL(file);
mediaEditorObjectUrls.add(url);
return url;
}
function releaseMediaEditorObjectUrl(url){
if(!mediaEditorObjectUrls.delete(url))return;
URL.revokeObjectURL(url);
}
function releasePsnMediaEditorResources(){
mediaEditorSessionToken++;
for(const url of mediaEditorObjectUrls)URL.revokeObjectURL(url);
mediaEditorObjectUrls.clear();
mediaCropOriginalImageData = null;
mediaCropWorkingImageData = null;
mediaCropRotating = false;
currentPreviewFile = null;
editorUndoHistory.length = 0;
const image = document.getElementById('crop-image-target');
if(image)image.onload = image.onerror = null;
};
let currentEditorColor = '#ff4444';
function unlockMediaEditorModalSize(){
mediaEditorCropPreviewSlot = null;
const modal = document.getElementById('modal-sys-crop');
const content = modal ? modal.querySelector('.sys-modal-content'):null;
const body = modal ? modal.querySelector('.sys-modal-body'):null;
mediaEditorLockedModalSize = null;
if(modal)modal.classList.remove('media-editor-size-locked');
if(content){
content.style.width = '';
content.style.height = '';
content.style.maxHeight = '';
content.style.display = '';
content.style.flexDirection = '';
}
if(body){
body.style.flex = '';
body.style.minHeight = '';
body.style.overflow = '';
}
}
function lockMediaEditorModalSize(){
const modal = document.getElementById('modal-sys-crop');
const content = modal ? modal.querySelector('.sys-modal-content'):null;
const body = modal ? modal.querySelector('.sys-modal-body'):null;
if(!modal || !content)return null;
if(mediaEditorLockedModalSize)return mediaEditorLockedModalSize;
const rect = content.getBoundingClientRect();
const viewportW = window.innerWidth || document.documentElement.clientWidth || 500;
const viewportH = window.innerHeight || document.documentElement.clientHeight || 700;
const lockedWidth = Math.max(1,Math.min(Math.round(rect.width || content.offsetWidth || 1),viewportW - 8));
const lockedHeight = Math.max(1,Math.min(Math.round(rect.height || content.offsetHeight || 1),viewportH - 8));
mediaEditorLockedModalSize ={width:lockedWidth,height:lockedHeight};
modal.classList.add('media-editor-size-locked');
content.style.width = lockedWidth + 'px';
content.style.height = lockedHeight + 'px';
content.style.maxHeight = lockedHeight + 'px';
content.style.display = 'flex';
content.style.flexDirection = 'column';
if(body){
body.style.flex = '1 1 auto';
body.style.minHeight = '0';
body.style.overflow = 'hidden';
}
return mediaEditorLockedModalSize;
}
function getMediaEditorCropPreviewSlot(){
const wrapper = document.getElementById('editor-canvas-wrapper');
const stage = document.getElementById('editor-preview-stage');
const canvasContainer = document.getElementById('fabric-canvas-container');
const bounds = getMediaEditorPreviewBounds(wrapper);
const wrapperRect = wrapper ? wrapper.getBoundingClientRect():null;
const stageRect = stage ? stage.getBoundingClientRect():null;
const canvasRect = canvasContainer ? canvasContainer.getBoundingClientRect():null;
const visibleHeight =[
wrapperRect && wrapperRect.height,
stageRect && stageRect.height,
canvasRect && canvasRect.height
].find(value => value && value > 1);
return{
width:Math.max(1,Math.round(bounds.maxWidth || 1)),
height:Math.max(1,Math.round(Math.min((visibleHeight || bounds.maxHeight || 1),bounds.maxHeight || visibleHeight || 1)))
};
}
function lockMediaEditorCropPreviewSlot(){
const wrapper = document.getElementById('editor-canvas-wrapper');
mediaEditorCropPreviewSlot = getMediaEditorCropPreviewSlot();
if(wrapper){
wrapper.style.width = mediaEditorCropPreviewSlot.width + 'px';
wrapper.style.height = mediaEditorCropPreviewSlot.height + 'px';
wrapper.style.maxWidth = '100%';
wrapper.style.margin = '0 auto 15px auto';
wrapper.style.position = 'relative';
wrapper.style.display = 'flex';
wrapper.style.alignItems = 'center';
wrapper.style.justifyContent = 'center';
wrapper.style.overflow = 'hidden';
wrapper.style.background = 'transparent';
}
return mediaEditorCropPreviewSlot;
}
function unlockMediaEditorCropPreviewSlot(){
mediaEditorCropPreviewSlot = null;
const wrapper = document.getElementById('editor-canvas-wrapper');
if(wrapper){
wrapper.style.display = '';
wrapper.style.alignItems = '';
wrapper.style.justifyContent = '';
wrapper.style.overflow = '';
wrapper.style.background = '';
}
}
function resetMediaEditorPreviewForNewImage(){
currentRotation = 0;
mediaCropOriginalImageData = null;
mediaCropWorkingImageData = null;
mediaCropRotating = false;
mediaEditorCropPreviewSlot = null;
if(cropperInstance){
cropperInstance.destroy();
cropperInstance = null;
}
const wrapper = document.getElementById('editor-canvas-wrapper');
const stage = document.getElementById('editor-preview-stage');
const canvasContainer = document.getElementById('fabric-canvas-container');
if(wrapper){
wrapper.style.opacity = '0';
wrapper.style.width = 'auto';
wrapper.style.height = 'auto';
wrapper.style.maxWidth = '100%';
wrapper.style.margin = '0 auto 15px auto';
wrapper.style.display = 'block';
wrapper.style.alignItems = '';
wrapper.style.justifyContent = '';
wrapper.style.overflow = 'hidden';
wrapper.style.background = 'transparent';
}
if(stage){
stage.innerHTML = '<img id="crop-image-target" src="" style="max-width: 100%; max-height: 300px; display: none; object-fit: contain;">';
stage.style.width = 'auto';
stage.style.height = 'auto';
stage.style.minHeight = '0';
stage.style.maxWidth = '100%';
stage.style.maxHeight = '300px';
stage.style.marginBottom = '0';
}
if(canvasContainer){
canvasContainer.innerHTML = '<canvas id="main-editor-canvas"></canvas>';
canvasContainer.style.display = 'flex';
canvasContainer.style.opacity = '0';
canvasContainer.style.width = 'auto';
canvasContainer.style.height = 'auto';
canvasContainer.style.maxWidth = '100%';
canvasContainer.style.left = '0';
canvasContainer.style.top = '0';
canvasContainer.style.transform = 'none';
}
return document.getElementById('crop-image-target');
}
function revealMediaEditorPreview(){
const wrapper = document.getElementById('editor-canvas-wrapper');
const canvasContainer = document.getElementById('fabric-canvas-container');
if(wrapper)wrapper.style.opacity = '1';
if(canvasContainer)canvasContainer.style.opacity = '1';
}
function openCropModal(file,options){
bindMediaEditorBrushControl();
const replaceIndex = options && Number.isInteger(options.replacePendingIndex)? options.replacePendingIndex:null;
window.__mediaEditorReplacePendingIndex = replaceIndex;
unlockMediaEditorModalSize();
if((window.__mediaEditorTarget || 'chat')=== 'chat' && typeof suppressChatInputSuggestions === 'function')suppressChatInputSuggestions(1600);
releasePsnMediaEditorResources();
const sessionToken = ++mediaEditorSessionToken;
currentPreviewFile = file;
currentPreviewFileName = file.name || "image.png";
editorUndoHistory =[];
currentRotation = 0;
turnOffFabricTools();
unlockMediaEditorCropPreviewSlot();
document.getElementById('crop-controls').style.display = 'none';
document.getElementById('editor-toolbar').style.display = 'flex';
const confirmBtn = document.getElementById('btn-confirm-crop');
confirmBtn.innerHTML = '<i class="fas fa-check"></i> CONFIRM & UPLOAD';
confirmBtn.style.background = 'var(--ps-blue)';
confirmBtn.onclick = confirmAndUploadMedia;
confirmBtn.style.pointerEvents = 'auto';
if(activeEditorCanvas){
activeEditorCanvas.dispose();
activeEditorCanvas = null;
}
const imgTarget = resetMediaEditorPreviewForNewImage();
const objectUrl = createMediaEditorObjectUrl(file);
const modal = document.getElementById('modal-sys-crop');
modal.style.display = 'flex';
requestAnimationFrame(()=>{if(sessionToken===mediaEditorSessionToken)modal.classList.add('show');});
if(!imgTarget){releaseMediaEditorObjectUrl(objectUrl);return;}
imgTarget.onload =()=>{
requestAnimationFrame(()=>{
if(sessionToken !== mediaEditorSessionToken)return;
initFabricCanvas(imgTarget,objectUrl);
imgTarget.style.display = 'none';
revealMediaEditorPreview();
imgTarget.onload = null;
});
};
imgTarget.onerror =()=>{imgTarget.onerror = null;releaseMediaEditorObjectUrl(objectUrl);};
imgTarget.src = objectUrl;
};
let editorScaleFactor = 1;
function getMediaEditorPreviewBounds(wrapper){
const isMobile = window.matchMedia && window.matchMedia('(max-width: 768px)').matches;
if(mediaEditorCropPreviewSlot){
return{
maxWidth:Math.max(1,Math.round(mediaEditorCropPreviewSlot.width || 1)),
maxHeight:Math.max(1,Math.round(mediaEditorCropPreviewSlot.height || 1))
};
}
const body = document.querySelector('#modal-sys-crop .sys-modal-body');
const rawWidth =(body && body.clientWidth)||(wrapper && wrapper.parentElement && wrapper.parentElement.clientWidth)|| 460;
const maxWidth = Math.max(240,Math.min(rawWidth,isMobile ? rawWidth:460));
const maxHeight = isMobile ? 280:300;
return{maxWidth,maxHeight};
}
function sizeMediaEditorStage(width,height){
const wrapper = document.getElementById('editor-canvas-wrapper');
const stage = document.getElementById('editor-preview-stage');
const canvasContainer = document.getElementById('fabric-canvas-container');
if(!wrapper || !stage || !canvasContainer)return;
const safeWidth = Math.max(1,Math.round(width || 1));
const safeHeight = Math.max(1,Math.round(height || 1));
const cropControls = document.getElementById('crop-controls');
const cropModeActive = cropControls && cropControls.style.display !== 'none';
const fixedSlot = cropModeActive && mediaEditorCropPreviewSlot ? mediaEditorCropPreviewSlot:null;
if(fixedSlot){
wrapper.style.width = fixedSlot.width + 'px';
wrapper.style.height = fixedSlot.height + 'px';
wrapper.style.display = 'flex';
wrapper.style.alignItems = 'center';
wrapper.style.justifyContent = 'center';
wrapper.style.overflow = 'hidden';
wrapper.style.background = 'transparent';
}else{
wrapper.style.width = safeWidth + 'px';
wrapper.style.height = safeHeight + 'px';
wrapper.style.display = 'block';
wrapper.style.alignItems = '';
wrapper.style.justifyContent = '';
wrapper.style.overflow = 'hidden';
wrapper.style.background = 'transparent';
}
wrapper.style.maxWidth = '100%';
wrapper.style.margin = '0 auto 15px auto';
wrapper.style.position = 'relative';
stage.style.width = safeWidth + 'px';
stage.style.height = safeHeight + 'px';
stage.style.minHeight = '0';
stage.style.maxWidth = '100%';
stage.style.maxHeight = safeHeight + 'px';
stage.style.margin = '0';
stage.style.marginBottom = '0';
stage.style.position = 'relative';
canvasContainer.style.width = safeWidth + 'px';
canvasContainer.style.height = safeHeight + 'px';
canvasContainer.style.maxWidth = '100%';
canvasContainer.style.maxHeight = safeHeight + 'px';
canvasContainer.style.left = fixedSlot ? '50%':'0';
canvasContainer.style.top = fixedSlot ? '50%':'0';
canvasContainer.style.transform = fixedSlot ? 'translate(-50%, -50%)':'none';
}
function prepareMediaCropImageStage(imgElement){
const wrapper = document.getElementById('editor-canvas-wrapper');
if(!imgElement || !imgElement.naturalWidth || !imgElement.naturalHeight)return;
const bounds = getMediaEditorPreviewBounds(wrapper);
const scale = Math.min(bounds.maxWidth / imgElement.naturalWidth,bounds.maxHeight / imgElement.naturalHeight,1);
const finalWidth = Math.max(1,Math.round(imgElement.naturalWidth * scale));
const finalHeight = Math.max(1,Math.round(imgElement.naturalHeight * scale));
sizeMediaEditorStage(finalWidth,finalHeight);
imgElement.removeAttribute('width');
imgElement.removeAttribute('height');
imgElement.style.display = 'block';
imgElement.style.width = finalWidth + 'px';
imgElement.style.height = finalHeight + 'px';
imgElement.style.maxWidth = 'none';
imgElement.style.maxHeight = 'none';
imgElement.style.margin = '0';
imgElement.style.transform = 'none';
imgElement.style.objectFit = 'contain';
}
function syncMediaCropperToStage(){
const stage = document.getElementById('editor-preview-stage');
if(!stage || !cropperInstance)return;
const containerData = cropperInstance.getContainerData();
const stageRect = containerData?.width && containerData?.height ? null:stage.getBoundingClientRect();
const targetWidth = Math.max(1,Math.round(containerData?.width || stageRect?.width || stage.offsetWidth || 1));
const targetHeight = Math.max(1,Math.round(containerData?.height || stageRect?.height || stage.offsetHeight || 1));
cropperInstance.setCanvasData({
left:0,
top:0,
width:targetWidth,
height:targetHeight
});
cropperInstance.setCropBoxData({
left:0,
top:0,
width:targetWidth,
height:targetHeight
});
}
function createMediaCropper(imgElement){
if(cropperInstance){cropperInstance.destroy();cropperInstance = null;}
prepareMediaCropImageStage(imgElement);
const stage = document.getElementById('editor-preview-stage');
const stageRect = stage ? stage.getBoundingClientRect():null;
const cropStageWidth = Math.max(1,Math.round((stageRect && stageRect.width)||(stage && stage.offsetWidth)|| imgElement.offsetWidth || 1));
const cropStageHeight = Math.max(1,Math.round((stageRect && stageRect.height)||(stage && stage.offsetHeight)|| imgElement.offsetHeight || 1));
cropperInstance = new Cropper(imgElement,{
viewMode:1,
dragMode:'move',
aspectRatio:NaN,
cropBoxMovable:true,
cropBoxResizable:true,
autoCropArea:1,
zoomable:true,
background:false,
responsive:false,
restore:false,
minContainerWidth:cropStageWidth,
minContainerHeight:cropStageHeight,
toggleDragModeOnDblclick:false,
ready(){
requestAnimationFrame(()=>{
syncMediaCropperToStage();
setTimeout(syncMediaCropperToStage,40);
setTimeout(syncMediaCropperToStage,120);
});
}
});
}
function loadMediaCropImage(dataUrl){
const stage = document.getElementById('editor-preview-stage');
if(!stage)return;
if(cropperInstance){
cropperInstance.destroy();
cropperInstance = null;
}
stage.innerHTML = '<img id="crop-image-target" src="" style="display: block; object-fit: contain;">';
const imgTarget = document.getElementById('crop-image-target');
if(!imgTarget)return;
imgTarget.onload =()=>{
imgTarget.style.display = 'block';
createMediaCropper(imgTarget);
imgTarget.onload = null;
mediaCropRotating = false;
};
imgTarget.style.width = 'auto';
imgTarget.style.height = 'auto';
imgTarget.style.maxWidth = 'none';
imgTarget.style.maxHeight = 'none';
imgTarget.style.margin = '0';
imgTarget.style.transform = 'none';
imgTarget.src = dataUrl;
}
function rotateMediaCropImageData(dataUrl,degree,callback){
const img = new Image();
img.onload =()=>{
const normalized =((degree % 360)+ 360)% 360;
const sideways = normalized === 90 || normalized === 270;
const canvas = document.createElement('canvas');
canvas.width = sideways ? img.naturalHeight:img.naturalWidth;
canvas.height = sideways ? img.naturalWidth:img.naturalHeight;
const ctx = canvas.getContext('2d');
if(normalized === 90){
ctx.translate(canvas.width,0);
ctx.rotate(Math.PI / 2);
}else if(normalized === 180){
ctx.translate(canvas.width,canvas.height);
ctx.rotate(Math.PI);
}else if(normalized === 270){
ctx.translate(0,canvas.height);
ctx.rotate(-Math.PI / 2);
}
ctx.drawImage(img,0,0);
callback(canvas.toDataURL('image/png'));
};
img.src = dataUrl;
}
function initFabricCanvas(imgElement,imgUrl){
const canvasElement = document.getElementById('main-editor-canvas');
const wrapper = document.getElementById('editor-canvas-wrapper');
const bounds = getMediaEditorPreviewBounds(wrapper);
const scale = Math.min(bounds.maxWidth / imgElement.naturalWidth,bounds.maxHeight / imgElement.naturalHeight,1);
editorScaleFactor = 1 / scale;
const finalWidth = Math.max(1,Math.round(imgElement.naturalWidth * scale));
const finalHeight = Math.max(1,Math.round(imgElement.naturalHeight * scale));
sizeMediaEditorStage(finalWidth,finalHeight);
canvasElement.width = finalWidth;
canvasElement.height = finalHeight;
activeEditorCanvas = new fabric.Canvas('main-editor-canvas',{
width:finalWidth,
height:finalHeight,
selection:true,
isDrawingMode:false
});
activeEditorCanvas.on('path:created',function(){
saveEditorState();
});
activeEditorCanvas.freeDrawingBrush.color = currentEditorColor;
activeEditorCanvas.freeDrawingBrush.width = parseInt(document.getElementById('brush-size').value,10);
const canvas = activeEditorCanvas;
fabric.Image.fromURL(imgUrl,function(oImg){
try{
if(activeEditorCanvas !== canvas || !oImg)return;
oImg.scale(scale);
oImg.set({selectable:false,evented:false});
canvas.setBackgroundImage(oImg,canvas.renderAll.bind(canvas));
saveEditorState();
}finally{
releaseMediaEditorObjectUrl(imgUrl);
}
});
}
function toggleMediaCrop(){
if(typeof playUiClick === 'function')playUiClick();
turnOffFabricTools();
document.getElementById('editor-toolbar').style.display = 'none';
document.getElementById('crop-controls').style.display = 'flex';
lockMediaEditorModalSize();
lockMediaEditorCropPreviewSlot();
const imgTarget = document.getElementById('crop-image-target');
const canvasContainer = document.getElementById('fabric-canvas-container');
const confirmBtn = document.getElementById('btn-confirm-crop');
const tempImgData = activeEditorCanvas.toDataURL({
format:'png',
quality:1.0,
multiplier:editorScaleFactor
});
canvasContainer.style.display = 'none';
imgTarget.style.display = 'block';
currentRotation = 0;
mediaCropOriginalImageData = tempImgData;
mediaCropWorkingImageData = tempImgData;
loadMediaCropImage(mediaCropWorkingImageData);
confirmBtn.innerHTML = '<i class="fas fa-crop-alt"></i> APPLY CROP';
confirmBtn.style.background = '#ff9800';
confirmBtn.onclick = applyCropOnly;
};
function rotateAndAdjust(degree){
if(!cropperInstance || mediaCropRotating)return;
if(typeof playUiClick === 'function')playUiClick();
lockMediaEditorModalSize();
if(!mediaEditorCropPreviewSlot)lockMediaEditorCropPreviewSlot();
mediaCropRotating = true;
currentRotation =(currentRotation + degree + 360)% 360;
const imgTarget = document.getElementById('crop-image-target');
mediaCropWorkingImageData = imgTarget ? imgTarget.src:mediaCropWorkingImageData;
if(cropperInstance){
cropperInstance.destroy();
cropperInstance = null;
}
const sessionToken = mediaEditorSessionToken;
rotateMediaCropImageData(mediaCropWorkingImageData,degree,(rotatedData)=>{
if(sessionToken !== mediaEditorSessionToken)return;
mediaCropWorkingImageData = rotatedData;
loadMediaCropImage(mediaCropWorkingImageData);
});
};
function resetMediaCrop(){
if(!mediaCropOriginalImageData || mediaCropRotating)return;
if(typeof playUiBack === 'function')playUiBack();
mediaCropRotating = true;
currentRotation = 0;
mediaCropWorkingImageData = mediaCropOriginalImageData;
if(cropperInstance){
cropperInstance.destroy();
cropperInstance = null;
}
loadMediaCropImage(mediaCropWorkingImageData);
};
function cancelMediaCrop(){
if(typeof playUiBack === 'function')playUiBack();
if(cropperInstance){cropperInstance.destroy();cropperInstance = null;}
mediaCropOriginalImageData = null;
mediaCropWorkingImageData = null;
mediaCropRotating = false;
unlockMediaEditorCropPreviewSlot();
document.getElementById('crop-controls').style.display = 'none';
document.getElementById('editor-toolbar').style.display = 'flex';
document.getElementById('crop-image-target').style.display = 'none';
document.getElementById('fabric-canvas-container').style.display = 'flex';
const confirmBtn = document.getElementById('btn-confirm-crop');
confirmBtn.innerHTML = '<i class="fas fa-check"></i> CONFIRM & UPLOAD';
confirmBtn.style.background = 'var(--psn-theme-solid,var(--ps-blue))';
confirmBtn.onclick = confirmAndUploadMedia;
};
function applyCropOnly(){
if(!cropperInstance)return;
if(typeof playUiSuccess === 'function')playUiSuccess();
const btn = document.getElementById('btn-confirm-crop');
btn.innerHTML = '<i class="fas fa-spinner fa-spin"></i> PREPARING...';
btn.style.pointerEvents = 'none';
const sessionToken = mediaEditorSessionToken;
cropperInstance.getCroppedCanvas({
imageSmoothingEnabled:true,
imageSmoothingQuality:'high'
}).toBlob((blob)=>{
if(!blob || sessionToken !== mediaEditorSessionToken)return;
currentPreviewFile = new File([blob],currentPreviewFileName,{type:"image/png"});
const imgTarget = document.getElementById('crop-image-target');
const objectUrl = createMediaEditorObjectUrl(currentPreviewFile);
cropperInstance.destroy();
cropperInstance = null;
mediaCropOriginalImageData = null;
mediaCropWorkingImageData = null;
mediaCropRotating = false;
document.getElementById('crop-controls').style.display = 'none';
document.getElementById('editor-toolbar').style.display = 'flex';
btn.innerHTML = '<i class="fas fa-check"></i> CONFIRM & UPLOAD';
btn.style.background = 'var(--psn-theme-solid,var(--ps-blue))';
btn.style.pointerEvents = 'auto';
btn.onclick = confirmAndUploadMedia;
if(!imgTarget){releaseMediaEditorObjectUrl(objectUrl);return;}
imgTarget.onload =()=>{
if(sessionToken !== mediaEditorSessionToken)return;
if(activeEditorCanvas){
activeEditorCanvas.dispose();
activeEditorCanvas = null;
}
document.getElementById('fabric-canvas-container').innerHTML = '<canvas id="main-editor-canvas"></canvas>';
initFabricCanvas(imgTarget,objectUrl);
imgTarget.style.display = 'none';
document.getElementById('fabric-canvas-container').style.display = 'flex';
imgTarget.onload = null;
};
imgTarget.onerror =()=>{imgTarget.onerror = null;releaseMediaEditorObjectUrl(objectUrl);};
imgTarget.src = objectUrl;
},'image/png');
};
function turnOffFabricTools(){
if(activeEditorCanvas)activeEditorCanvas.isDrawingMode = false;
document.getElementById('brush-controls').style.display = 'none';
document.getElementById('editor-color-palette').style.display = 'none';
document.getElementById('editor-emoji-panel').style.display = 'none';
document.querySelectorAll('#editor-toolbar .action-btn').forEach(el =>{
el.style.background = 'rgba(255,255,255,0.1)';
el.style.borderColor = 'rgba(255,255,255,0.2)';
});
}
function toggleDrawingMode(){
if(!activeEditorCanvas)return;
if(typeof playUiClick === 'function')playUiClick();
const isDrawing = activeEditorCanvas.isDrawingMode;
turnOffFabricTools();
if(!isDrawing){
activeEditorCanvas.isDrawingMode = true;
document.getElementById('brush-controls').style.display = 'flex';
document.getElementById('editor-color-palette').style.display = 'flex';
const btn = document.getElementById('btn-tool-draw');
btn.style.background = 'rgba(var(--psn-tone-0070cc,0,112,204),0.3)';
btn.style.borderColor = 'var(--ps-blue)';
activeEditorCanvas.freeDrawingBrush.color = currentEditorColor;
activeEditorCanvas.freeDrawingBrush.width = parseInt(document.getElementById('brush-size').value,10);
}
};
let mediaEditorBrushControl=null;
function bindMediaEditorBrushControl(){
const brush=document.getElementById('brush-size');
if(!brush||brush===mediaEditorBrushControl)return;
mediaEditorBrushControl=brush;
brush.addEventListener('input',function(e){
if(activeEditorCanvas && activeEditorCanvas.freeDrawingBrush){
activeEditorCanvas.freeDrawingBrush.width = parseInt(e.target.value,10);
}
});
}
function addTextToCanvas(){
if(!activeEditorCanvas)return;
if(typeof playUiClick === 'function')playUiClick();
turnOffFabricTools();
document.getElementById('editor-color-palette').style.display = 'flex';
const btn = document.getElementById('btn-tool-text');
btn.style.background = 'rgba(var(--psn-tone-0070cc,0,112,204),0.3)';
btn.style.borderColor = 'var(--ps-blue)';
const text = new fabric.IText('Texto',{
left:50,top:50,
fontFamily:'sans-serif',
fill:currentEditorColor,
fontSize:40,
fontWeight:'bold',
borderColor:'var(--ps-blue)',
cornerColor:'white',
transparentCorners:false
});
activeEditorCanvas.add(text).setActiveObject(text);
activeEditorCanvas.renderAll();
saveEditorState();
};
function toggleEmojiPanel(){
if(typeof playUiClick === 'function')playUiClick();
const panel = document.getElementById('editor-emoji-panel');
const isHidden = panel.style.display === 'none';
turnOffFabricTools();
if(isHidden){
panel.style.display = 'flex';
const btn = document.getElementById('btn-tool-emoji');
btn.style.background = 'rgba(var(--psn-tone-0070cc,0,112,204),0.3)';
btn.style.borderColor = 'var(--ps-blue)';
}
};
function addStickerToCanvas(emoji){
if(!activeEditorCanvas)return;
if(typeof playUiClick === 'function')playUiClick();
const sticker = new fabric.Text(emoji,{
left:100,top:100,
fontSize:60,
borderColor:'var(--ps-blue)',
cornerColor:'white',
transparentCorners:false
});
activeEditorCanvas.add(sticker).setActiveObject(sticker);
turnOffFabricTools();
saveEditorState();
};
function setEditorColor(color){
if(typeof playUiClick === 'function')playUiClick();
currentEditorColor = color;
if(activeEditorCanvas){
activeEditorCanvas.freeDrawingBrush.color = color;
const activeObj = activeEditorCanvas.getActiveObject();
if(activeObj && activeObj.type === 'i-text'){
activeObj.set('fill',color);
activeEditorCanvas.renderAll();
saveEditorState();
}
}
};
function editorUndo(){
if(!activeEditorCanvas || editorUndoHistory.length <= 1)return;
if(typeof playUiBack === 'function')playUiBack();
editorUndoHistory.pop();
const previousState = editorUndoHistory[editorUndoHistory.length - 1];
activeEditorCanvas.loadFromJSON(previousState,function(){
activeEditorCanvas.renderAll();
});
};
function saveEditorState(){
if(!activeEditorCanvas)return;
const json = JSON.stringify(activeEditorCanvas.toJSON(['selectable','evented']));
if(editorUndoHistory.length > 0 && editorUndoHistory[editorUndoHistory.length - 1]=== json)return;
editorUndoHistory.push(json);
if(editorUndoHistory.length > 30)editorUndoHistory.shift();
}
function deleteSelectedObject(){
if(!activeEditorCanvas)return;
const activeObjects = activeEditorCanvas.getActiveObjects();
if(activeObjects.length > 0){
activeObjects.forEach(obj =>{
activeEditorCanvas.remove(obj);
});
activeEditorCanvas.discardActiveObject().renderAll();
if(typeof playUiRemove === 'function')playUiRemove();
saveEditorState();
}
};
async function replacePendingImageWithEditedFile(file,index){
if(!file || !Number.isInteger(index)|| !pendingImages || !pendingImages[index]){
window.__mediaEditorReplacePendingIndex = null;
processAndSendImage([file]);
return;
}
const oldUrl = pendingImages[index];
const previewUrl = URL.createObjectURL(file);
pendingImages[index]= previewUrl;
showImagePreview();
setChatImageReplacementPending(1);
try{
const url = await uploadToCloudinary(file);
const currentIndex = pendingImages.indexOf(previewUrl);
if(url && currentIndex !== -1){
pendingImages[currentIndex]= url;
updatePendingPreviewThumbnail(previewUrl,url);
if(typeof playUiSuccess === 'function')playUiSuccess();
}else if(!url && currentIndex !== -1){
pendingImages[currentIndex]= oldUrl;
updatePendingPreviewThumbnail(previewUrl,oldUrl);
}
}catch(err){
const currentIndex = pendingImages.indexOf(previewUrl);
if(currentIndex !== -1){
pendingImages[currentIndex]= oldUrl;
updatePendingPreviewThumbnail(previewUrl,oldUrl);
}
console.error('Edited image upload error:',err);
alert('An error occurred while updating the image.');
}finally{
window.__mediaEditorReplacePendingIndex = null;
setChatImageReplacementPending(-1);
URL.revokeObjectURL(previewUrl);
if(typeof updateChatUploadPendingUi === 'function')updateChatUploadPendingUi();
}
}
async function exportMediaEditorPng(canvas,multiplier){
let output = null;
if(typeof canvas.toCanvasElement === 'function'){
try{
output = canvas.toCanvasElement(multiplier);
if(output && typeof output.toBlob === 'function'){
const blob = await new Promise((resolve,reject)=>{
try{output.toBlob(resolve,'image/png');}catch(error){reject(error);}
});
if(blob)return blob;
}
}catch(_){
}finally{
if(output && output !== canvas.lowerCanvasEl && output !== canvas.upperCanvasEl){
output.width = 0;
output.height = 0;
}
}
}
const dataUrl = canvas.toDataURL({format:'png',quality:1.0,multiplier});
return fetch(dataUrl).then(response => response.blob());
}
function confirmAndUploadMedia(){
if(!activeEditorCanvas)return;
if(typeof playUiClick === 'function')playUiClick();
const btn = document.getElementById('btn-confirm-crop');
btn.innerHTML = '<i class="fas fa-spinner fa-spin"></i> PREPARING...';
btn.style.pointerEvents = 'none';
const canvas = activeEditorCanvas;
const sessionToken = mediaEditorSessionToken;
canvas.discardActiveObject().renderAll();
exportMediaEditorPng(canvas,editorScaleFactor).then(blob =>{
if(sessionToken !== mediaEditorSessionToken || activeEditorCanvas !== canvas)return;
const finalFile = new File([blob],currentPreviewFileName,{type:"image/png"});
const target = window.__mediaEditorTarget || 'chat';
const broadcastDraft=target==='admin-broadcast'?window.__adminBroadcastCropDraft:null;
const replaceIndex = target === 'chat' && Number.isInteger(window.__mediaEditorReplacePendingIndex)? window.__mediaEditorReplacePendingIndex:null;
btn.innerHTML = '<i class="fas fa-check"></i> CONFIRM & UPLOAD';
btn.style.pointerEvents = 'auto';
window.__mediaEditorConfirming = true;
closeSysModal(null,'modal-sys-crop');
window.__mediaEditorConfirming = false;
if(target === 'admin-broadcast' && typeof adminAddBroadcastFilesDirect === 'function'){
window.__mediaEditorReplacePendingIndex = null;
adminAddBroadcastFilesDirect([finalFile],broadcastDraft);
}else if(target === 'direct' && typeof window.processAndSendDirectImage === 'function'){
window.__mediaEditorReplacePendingIndex = null;
window.processAndSendDirectImage([finalFile]);
}else if(Number.isInteger(replaceIndex)){
replacePendingImageWithEditedFile(finalFile,replaceIndex);
}else{
window.__mediaEditorReplacePendingIndex = null;
processAndSendImage([finalFile]);
}
}).catch(error =>{
if(sessionToken !== mediaEditorSessionToken || activeEditorCanvas !== canvas)return;
btn.innerHTML = '<i class="fas fa-check"></i> CONFIRM & UPLOAD';
btn.style.pointerEvents = 'auto';
console.error('[MEDIA EDITOR] Could not export image:',error);
if(typeof playUiError === 'function')playUiError();
alert('The image could not be prepared. Please try again.');
});
};
function confirmMediaEditorFromKeyboard(){
if(!window.isMediaEditorModalOpen || !window.isMediaEditorModalOpen())return false;
const activeObj = activeEditorCanvas && typeof activeEditorCanvas.getActiveObject === 'function'
? activeEditorCanvas.getActiveObject()
:null;
if(activeObj && activeObj.isEditing)return false;
const btn = document.getElementById('btn-confirm-crop');
if(!btn || btn.style.pointerEvents === 'none' || btn.disabled)return true;
btn.click();
return true;
};
window.__psnMediaEditor={toggleMediaCrop,rotateAndAdjust,resetMediaCrop,cancelMediaCrop,applyCropOnly,toggleDrawingMode,addTextToCanvas,toggleEmojiPanel,addStickerToCanvas,setEditorColor,editorUndo,deleteSelectedObject,confirmAndUploadMedia,openCropModal,releasePsnMediaEditorResources,unlockMediaEditorModalSize,unlockMediaEditorCropPreviewSlot,confirmMediaEditorFromKeyboard};
})();
