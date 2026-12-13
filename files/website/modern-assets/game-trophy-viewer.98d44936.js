(function(){
function getGameTrophySpoilerData(game,trophy,index){
const named = String(trophy.n || trophy.trophyName || '').trim();
const description = String(trophy.d || trophy.trophyDetail || trophy.description || '').trim();
return{name:named || `Trophy ${index + 1}`,hasGuide:!!named,description:description || 'No description available.',icon:getExternalTrophyIconUrl(game,trophy)};
}
function gameTrophyImageHtml(iconUrl,trophyName){
return iconUrl ? `<img class="game-trophy-icon-img" loading="lazy" src="${escapeGameTrophyHtml(iconUrl)}" alt="${escapeGameTrophyHtml(trophyName)}" onerror="this.replaceWith(Object.assign(document.createElement('div'), { className: 'game-trophy-icon-empty', innerHTML: '<i class=\'fas fa-image\'></i>' }))">`:'<div class="game-trophy-icon-empty"><i class="fas fa-image"></i></div>';
}
function gameTrophyGuideButtonHtml(game,trophyName){
return `<button type="button" class="game-trophy-guide-btn" data-guide-game="${escapeGameTrophyHtml(game.title)}" data-guide-trophy="${escapeGameTrophyHtml(trophyName)}" data-guide-platform="${escapeGameTrophyHtml(game.platform || 'PS3')}" title="Search trophy guide on YouTube" aria-label="Search trophy guide on YouTube" onmouseenter="if(typeof playUiArrow === 'function') playUiArrow();" onclick="return playTrophyGuideFromButton(this,event)"><i class="fab fa-youtube" aria-hidden="true"></i></button>`;
}
function revealGameTrophySpoiler(button,event){
event?.stopPropagation();
const row = button?.closest('.game-trophy-card.is-spoiler-hidden');
const session = gameTrophySpoilerSession;
if(!row || !session || !session.list.contains(row)|| !button.isConnected)return false;
const index = Number(row.dataset.trophySpoilerIndex);
const trophy = session.game.trophies[index];
if(!trophy || !Number.isInteger(index)|| Number(trophy.h || trophy.hidden || 0)!== 1)return false;
const info = getGameTrophySpoilerData(session.game,trophy,index);
const image = row.querySelector('.game-trophy-spoiler-icon');
const title = row.querySelector('.game-trophy-info h3');
const desc = row.querySelector('.game-trophy-desc');
if(!image || !title || !desc)return false;
if(typeof playUiClick === 'function')playUiClick();
image.insertAdjacentHTML('beforebegin',gameTrophyImageHtml(info.icon,info.name));
image.remove();
title.outerHTML = `<h3>${escapeGameTrophyHtml(info.name)}</h3>`;
desc.outerHTML = `<div class="game-trophy-desc">${escapeGameTrophyHtml(info.description)}</div>`;
row.classList.remove('is-spoiler-hidden');
row.classList.add('is-spoiler-revealing');
delete row.dataset.trophySpoilerIndex;
if(info.hasGuide){
button.classList.remove('game-trophy-reveal-btn');
button.dataset.guideGame = session.game.title;
button.dataset.guideTrophy = info.name;
button.dataset.guidePlatform = session.game.platform || 'PS3';
button.title = 'Search trophy guide on YouTube';
button.setAttribute('aria-label',button.title);
button.removeAttribute('onclick');
button.onclick = e => window.playTrophyGuideFromButton(button,e);
button.innerHTML = '<i class="fab fa-youtube" aria-hidden="true"></i>';
}else{
const heading = row.querySelector('.game-trophy-info h3');
if(document.activeElement === button && heading){heading.tabIndex=-1;heading.focus({preventScroll:true});}
button.remove();
row.querySelector('.game-trophy-right')?.classList.remove('has-guide');
}
setTimeout(()=>row.classList.remove('is-spoiler-revealing'),350);
return false;
};
function renderGameTrophyModal(game,openToken){
const trophyModal = document.getElementById('game-trophy-modal');
const titleEl = document.getElementById('game-trophy-modal-title');
const summaryEl = document.getElementById('game-trophy-summary');
const listEl = document.getElementById('game-trophy-list');
if(!trophyModal || !summaryEl || !listEl)return;
if(!game||openToken!==gameTrophyModalOpenToken)return;
const counts ={platinum:0,gold:0,silver:0,bronze:0};
game.trophies.forEach(trophy => counts[getExternalTrophyGrade(trophy.t || trophy.trophyType)]++);
if(titleEl)titleEl.innerHTML = `<i class="fas fa-trophy"></i><span>Trophy List</span>`;
summaryEl.innerHTML = `
			<div class="game-trophy-summary-main">
				<div class="game-trophy-summary-title trophy-game-title" data-no-translate="true" translate="no">${escapeGameTrophyHtml(game.title)}</div>
				<div class="game-trophy-summary-sub">${escapeGameTrophyHtml(game.npCommunicationId)} · ${escapeGameTrophyHtml(game.platform || 'PlayStation')} · v${escapeGameTrophyHtml(game.trophySetVersion || '1.00')}</div>
			</div>
			<div class="game-trophy-counts">
				<span title="Platinum">${getExternalTrophyGradeIconHtml('platinum')}${counts.platinum}</span>
				<span title="Gold">${getExternalTrophyGradeIconHtml('gold')}${counts.gold}</span>
				<span title="Silver">${getExternalTrophyGradeIconHtml('silver')}${counts.silver}</span>
				<span title="Bronze">${getExternalTrophyGradeIconHtml('bronze')}${counts.bronze}</span>
			</div>
		`;
const rgbMap ={platinum:'0,240,255',gold:'255,204,0',silver:'192,192,192',bronze:'205,127,50'};
const colorMap ={platinum:'#00f0ff',gold:'#ffcc00',silver:'#c0c0c0',bronze:'#cd7f32'};
const labelMap ={platinum:'Platinum',gold:'Gold',silver:'Silver',bronze:'Bronze'};
const html = game.trophies.map((trophy,index)=>{
const grade = getExternalTrophyGrade(trophy.t || trophy.trophyType);
const isHidden = Number(trophy.h || trophy.hidden || 0)=== 1;
const info = isHidden ? null:getGameTrophySpoilerData(game,trophy,index);
const canReveal = isHidden && !!(trophy.n || trophy.trophyName || trophy.d || trophy.trophyDetail || trophy.description || trophy.i || trophy.trophyIconUrl || trophy.trophyIconPath || trophy.icon);
const trophyName = isHidden ? 'Hidden Trophy':info.name;
const trophyDesc = isHidden ?(canReveal ? 'Reveal this trophy to see its details.':'This trophy is hidden.'):info.description;
const hasGuide = !isHidden && info.hasGuide;
const animIndex = index % 15;
return `
                <div class="game-trophy-card anim-reveal${isHidden ? ' game-trophy-spoiler is-spoiler-hidden':''}"${canReveal ? ` data-trophy-spoiler-index="${index}"`:''} style="--tile-idx:${animIndex}; --trophy-rgb:${rgbMap[grade]}; --trophy-color:${colorMap[grade]};" onmouseenter="if(typeof playUiHover === 'function') playUiHover(); this.classList.remove('anim-reveal'); this.classList.add('no-anim');">
                    <div class="game-trophy-left">
                        ${isHidden ? '<div class="game-trophy-icon-empty game-trophy-spoiler-icon" aria-hidden="true"><i class="fas fa-lock"></i></div>':gameTrophyImageHtml(info.icon,trophyName)}
                        <div class="game-trophy-info">
                            <h3>${escapeGameTrophyHtml(trophyName)}</h3>
                            <div class="game-trophy-grade-line">${getExternalTrophyGradeIconHtml(grade)}<span>${labelMap[grade]}</span>${isHidden ? '<span class="game-trophy-hidden"><i class="fas fa-eye-slash"></i> Hidden</span>':''}</div>
                        </div>
                    </div>
                    <div class="game-trophy-divider"></div>
                    <div class="game-trophy-right${hasGuide || canReveal ? ' has-guide':''}">
                        <div class="game-trophy-desc">${escapeGameTrophyHtml(trophyDesc)}</div>
                        ${canReveal ? '<button type="button" class="game-trophy-guide-btn game-trophy-reveal-btn" title="Reveal trophy" aria-label="Reveal trophy" onmouseenter="if(typeof playUiArrow === \'function\') playUiArrow();" onclick="return revealGameTrophySpoiler(this,event)"><i class="fas fa-eye" aria-hidden="true"></i></button>':hasGuide ? gameTrophyGuideButtonHtml(game,trophyName):''}
                    </div>
                </div>
            `;
}).join('');
window.psnVirtualVerticalLists?.unregister(listEl,'replace');
gameTrophySpoilerSession ={list:listEl,game};
listEl.innerHTML = html || '<div class="game-trophy-empty"><i class="fas fa-trophy" style="font-size:28px; margin-bottom:10px; opacity:.35;"></i><div>No trophies found.</div></div>';
const bodyEl = trophyModal.querySelector('.sys-modal-body');
const alreadyVisible=trophyModal.style.display==='flex';
// An unopened overlay has no scroll box. Reset its position once before
// showing the new list rather than flushing the hidden DOM as well.
if(alreadyVisible){listEl.scrollTop=0;if(bodyEl)bodyEl.scrollTop=0;}
trophyModal.style.display = 'flex';
requestAnimationFrame(()=>{
if(openToken!==gameTrophyModalOpenToken||trophyModal.style.display==='none')return;
listEl.scrollTop = 0;
if(!alreadyVisible&&bodyEl)bodyEl.scrollTop=0;
trophyModal.classList.add('show');
window.psnVirtualVerticalLists?.register(listEl,{scope:trophyModal,rowSelector:'.game-trophy-card',settleMs:1500,
beforeMount:list=>{
const reveals=[...list.querySelectorAll('.game-trophy-card.anim-reveal')];
if(reveals.length){
const isRunning=a=>a.animationName==='trophyRevealLateral'&&(a.playState==='running'||a.pending);
let checked=false;
if(typeof list.getAnimations==='function'){
try{
const active=list.getAnimations({subtree:true}).filter(isRunning);
const targets=new Set(reveals);
if(active.some(a=>targets.has(a.effect?.target)))return false;
// Unknown effect targets retain the per-row compatibility path.
checked=active.every(a=>a.effect?.target);
}catch(e){}
}
if(!checked)for(const row of reveals)if(row.getAnimations?.().some(isRunning))return false;
}
for(const row of reveals){row.classList.remove('anim-reveal');row.classList.add('no-anim');}
return true;
}
});
});
};
window.__psnGameTrophyViewer={render:renderGameTrophyModal,reveal:revealGameTrophySpoiler};
})();
