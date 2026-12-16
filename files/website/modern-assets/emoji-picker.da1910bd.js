(function(){
const CHAT_EMOJI_COLUMNS = 8;
const CHAT_EMOJI_CELL_WIDTH_PX = 28;
const CHAT_EMOJI_CELL_HEIGHT_PX = 26;
const CHAT_EMOJI_GAP_PX = 6;
const CHAT_EMOJI_COLUMN_STEP_PX = CHAT_EMOJI_CELL_WIDTH_PX + CHAT_EMOJI_GAP_PX;
const CHAT_EMOJI_ROW_STEP_PX = CHAT_EMOJI_CELL_HEIGHT_PX + CHAT_EMOJI_GAP_PX;
const CHAT_EMOJI_TITLE_BLOCK_PX = 22;
const CHAT_EMOJI_CATEGORY_GAP_PX = 12;
const CHAT_EMOJI_CANVAS_WIDTH_PX =(CHAT_EMOJI_COLUMNS * CHAT_EMOJI_CELL_WIDTH_PX)+((CHAT_EMOJI_COLUMNS - 1)* CHAT_EMOJI_GAP_PX);
const CHAT_EMOJI_RASTER_DPR_MAX = 2;
function getChatEmojiRasterDpr(){return Math.max(1,Math.min(Number(window.devicePixelRatio)|| 1,CHAT_EMOJI_RASTER_DPR_MAX));}
let chatEmojiCategories = null;
function getChatEmojiCategories(){
return chatEmojiCategories || (chatEmojiCategories = [
{
id:'cat-faces',
icon:'fas fa-smile',
title:'Faces & Emotions',
emojis:['😀','😃','😄','😁','😆','😅','😂','🤣','🥲','☺️','😊','😇','🙂','🙃','😉','😌','😍','🥰','😘','😗','😙','😚','😋','😛','😝','😜','🤪','🤨','🧐','🤓','😎','🥸','🤩','🥳','😏','😒','😞','😔','😟','😕','🙁','☹️','😣','😖','😫','😩','🥺','😢','😭','😤','😠','😡','🤬','🤯','😳','🥵','🥶','😱','😨','😰','😥','😓','🤗','🤔','🫣','🤭','🤫','🤥','😶','😶‍🌫️','😐','😑','😬','🙄','😯','😦','😧','😮','😲','🥱','😴','🤤','😪','😮‍💨','😵','😵‍💫','🤐','🥴','🤢','🤮','🤧','😷','🤒','🤕','🤑','🤠','😈','👿','👹','👺','🤡','💩','👻','💀','☠️','👽','👾','🤖','🎃','🫠','🫡','🫢','🫣','🫤','🫥','🥹','✨','🌟','⭐️','💫','💥','💢','💦','💧','💤','💨']
},
{
id:'cat-hands',
icon:'fas fa-hand-paper',
title:'Hands & People',
emojis:['👋','🤚','🖐','✋','🖖','👌','🤌','🤏','✌️','🤞','🤟','🤘','🤙','👈','👉','👆','🖕','👇','☝️','👍','👎','✊','👊','🤛','🤜','👏','🙌','🫶','👐','🤲','🤝','🙏','✍️','💅','🤳','💪','🦾','🦵','🦶','👂','🦻','👃','🧠','🫀','🫁','🦷','🦴','👀','👁','👅','👄','🫦','💋','🩸','👶','👧','🧒','👦','👩','🧑','👨','👩‍🦱','🧑‍🦱','👨‍🦱','👩‍🦰','🧑‍🦰','👨‍🦰','👱‍♀️','👱','👱‍♂️','👩‍🦳','🧑‍🦳','👨‍🦳','👩‍🦲','🧑‍🦲','👨‍🦲','🧔‍♀️','🧔','🧔‍♂️','👵','🧓','👴','👮‍♀️','👮','👮‍♂️','👷‍♀️','👷','👷‍♂️','🕵️‍♀️','🕵️','🕵️‍♂️','👩‍⚕️','🧑‍⚕️','👨‍⚕️','🥷','🦸‍♂️','🦸‍♀️','🧛‍♂️','🧛‍♀️','🧙‍♂️','🧙‍♀️','🧚‍♂️','🧚‍♀️','👼','👸','🤴','👰','🤵','👯‍♀️','👯‍♂️','💃','🕺','🕴','🧖‍♀️','🧖‍♂️','🧗‍♀️','🧗‍♂️','🏇','🏄‍♀️','🏄‍♂️']
},
{
id:'cat-nature',
icon:'fas fa-leaf',
title:'Animals & Nature',
emojis:['🐶','🐱','🐭','🐹','🐰','🦊','🐻','🐼','🐻‍❄️','🐨','🐯','🦁','🐮','🐷','🐽','🐸','🐵','🙈','🙉','🙊','🐒','🐔','🐧','🐦','🐤','🐣','🐥','🦆','🦅','🦉','🦇','🐺','🐗','🐴','🦄','🐝','🪱','🐛','🦋','🐌','🐞','🐜','🪰','🪲','🪳','🦟','🦗','🕷','🕸','🦂','🐢','🐍','🦎','🦖','🦕','🐙','🦑','🦐','🦞','🦀','🐡','🐠','🐟','🐬','🐳','🐋','🦈','🦭','🐊','🐅','🐆','🦓','🦍','🦧','🦣','🐘','🦛','🦏','🐪','🐫','🦒','🦘','🐃','🐂','🐄','🐎','🐖','🐏','🐑','🦙','🐐','🦌','🐕','🐩','🦮','🐕‍🦺','🐈','🐈‍⬛','🪶','🐓','🦃','🦤','🦚','🦜','🕊','🐇','🦝','🦨','🦡','🦫','🦦','🦥','🐾','🐉','🐲','🌵','🎄','🌲','🌳','🌴','🪵','🌱','🌿','☘️','🍀','🪴','🎋','🍃','🍂','🍁','🍄','🐚','🪨','🌾','💐','🌷','🌹','🥀','🪷','🌺','🌸','🌼','🌻','🌞','🌝','🌕','🌙','🌎','🌍','🌏','🪐','💫','⭐️','🌟','✨','⚡️','☄️','🔥','🌪','🌈','☀️','☁️','🌧','⛈','❄️','💨','💧','💦','☔️','🌊']
},
{
id:'cat-food',
icon:'fas fa-hamburger',
title:'Food & Drink',
emojis:['🍏','🍎','🍐','🍊','🍋','🍌','🍉','🍇','🍓','🫐','🍈','🍒','🍑','🥭','🍍','🥥','🥝','🍅','🍆','🥑','🥦','🥬','🥒','🌶','🫑','🌽','🥕','🫒','🧄','🧅','🥔','🍠','🥐','🥯','🍞','🥖','🥨','🧀','🥚','🍳','🧈','🥞','🧇','🥓','🥩','🍗','🍖','🦴','🌭','🍔','🍟','🍕','🥪','🥙','🧆','🌮','🌯','🫔','🥗','🥘','🫕','🥫','🍝','🍜','🍲','🍛','🍣','🍱','🥟','🦪','🍤','🍙','🍚','🍘','🍥','🥠','🥮','🍢','🍡','🍧','🍨','🍦','🥧','🧁','🍰','🎂','🍮','🍭','🍬','🍫','🍿','🍩','🍪','🌰','🥜','🍯','🥛','🍼','🫖','☕️','🍵','🧃','🥤','🧋','🍶','🍺','🍻','🥂','🍷','🥃','🍸','🍹','🧉','🍾','🧊','🥄','🍴','🍽','🥣','🥡','🥢','🧂']
},
{
id:'cat-objects',
icon:'fas fa-futbol',
title:'Activities & Objects',
emojis:['⚽️','🏀','🏈','⚾️','🥎','🎾','🏐','🏉','🎱','🏓','🏸','🥅','⛳️','🪁','🏹','🎣','🤿','🥊','🥋','🛹','🛼','🎿','🏂','🏋️‍♀️','🏋️','🏋️‍♂️','🤺','🏇','🧘‍♀️','🏄','🏊‍♀️','🤽‍♀️','🚣','🧗‍♀️','🚵‍♀️','🚴‍♀️','🏆','🥇','🥈','🥉','🏅','🎖','🎫','🎟','🎪','🎭','🎨','🎬','🎤','🎧','🎼','🎹','🥁','🎷','🎺','🎸','🎻','🎲','♟️','🎯','🎳','🎮','🎰','🧩','📱','💻','⌨️','🖥','🖨️','🖱️','🕹️','💽','💾','💿','📀','📷','📸','📹','🎥','📽','🎞','📞','☎️','📺','📻','🎙','🧭','⏱','⏲','⏰','🕰','⌛️','⏳','📡','🔋','🔌','💡','🔦','🕯️','🧯','🛢️','💸','💵','💴','💶','💷','🪙','💰','💳','💎','⚖️','🪜','🧰','🪛','🔧','🔨','⚒','🛠','⛏️','🪚','🔩','⚙️','🧱','⛓','🧲','🔫','💣','🧨','','🔪','🗡️','⚔️','🛡️','🚬','⚰️','🪦','⚱️','🏺','🔮','📿','🧿','💈','⚗️','🔭','🔬','🕳️','🩹','🩺','💊','💉','🩸','🧬','🦠','🧫','🧪','🌡','🧹','🪠','🧺','🧻','🚽','🚰','🚿','🛁','🛀','🧼','🪥','🪒','🧽','🪣','🧴','🔔','🔑','🗝','🚪','🪑','🛋️','🛏️','🛌','🧸','🪆','🖼️','🪞','🪟','🛍','🛒','🎁','🎈','🎏','🎀','🪄','🪅','🎊','🎉','🎎','🏮','🎐','🧧','✉️','📩','📨','📧','💌','📥','📤','📦','🏷️','📪','📫','📬','📭','📮','📯','📜','📃','📄','🔖','🧾','📊','📈','📉','🗒️','🗓','📆','📅','🗑️','📇','🗃️','🗳️','🗄️','📋','📁','📂','🗂️','📰','🗞','📓','📔','📒','📕','📗','📘','📙','📚','📖','🔖','📍','🔗','📎','🖇','📐','📏','🧮','📌','✂️','🖊️','🖋️','✒️','🖌️','🖍️','📝','✏️','🔍','🔎','🔏','🔐','🔒','🔓']
}
]);
}
function normalizeChatEmojiSearch(value){return String(value || '').normalize('NFD').replace(/[\u0300-\u036f]/g,'').toLowerCase().trim();}
let chatEmojiSearchEntries = null;
function getChatEmojiSearchEntries(){
if(chatEmojiSearchEntries)return chatEmojiSearchEntries;
const searchNames = {"😀":"grinning face","😃":"smiling face with open mouth","😄":"smiling face with open mouth and smiling eyes","😁":"grinning face with smiling eyes","😆":"smiling face with open mouth and tightly-closed eyes","😅":"smiling face with open mouth and cold sweat","😂":"face with tears of joy","🤣":"rolling on the floor laughing","🥲":"smiling face with tear","☺️":"white smiling face","😊":"smiling face with smiling eyes","😇":"smiling face with halo","🙂":"slightly smiling face","🙃":"upside-down face","😉":"winking face","😌":"relieved face","😍":"smiling face with heart-shaped eyes","🥰":"smiling face with smiling eyes and three hearts","😘":"face throwing a kiss","😗":"kissing face","😙":"kissing face with smiling eyes","😚":"kissing face with closed eyes","😋":"face savouring delicious food","😛":"face with stuck-out tongue","😝":"face with stuck-out tongue and tightly-closed eyes","😜":"face with stuck-out tongue and winking eye","🤪":"grinning face with one large and one small eye","🤨":"face with one eyebrow raised","🧐":"face with monocle","🤓":"nerd face","😎":"smiling face with sunglasses","🥸":"disguised face","🤩":"grinning face with star eyes","🥳":"face with party horn and party hat","😏":"smirking face","😒":"unamused face","😞":"disappointed face","😔":"pensive face","😟":"worried face","😕":"confused face","🙁":"slightly frowning face","☹️":"white frowning face","😣":"persevering face","😖":"confounded face","😫":"tired face","😩":"weary face","🥺":"face with pleading eyes","😢":"crying face","😭":"loudly crying face","😤":"face with look of triumph","😠":"angry face","😡":"pouting face","🤬":"serious face with symbols covering mouth","🤯":"shocked face with exploding head","😳":"flushed face","🥵":"overheated face","🥶":"freezing face","😱":"face screaming in fear","😨":"fearful face","😰":"face with open mouth and cold sweat","😥":"disappointed but relieved face","😓":"face with cold sweat","🤗":"hugging face","🤔":"thinking face","🫣":"face with peeking eye","🤭":"smiling face with smiling eyes and hand covering mouth","🤫":"face with finger covering closed lips","🤥":"lying face","😶":"face without mouth","😶‍🌫️":"face without mouth fog","😐":"neutral face","😑":"expressionless face","😬":"grimacing face","🙄":"face with rolling eyes","😯":"hushed face","😦":"frowning face with open mouth","😧":"anguished face","😮":"face with open mouth","😲":"astonished face","🥱":"yawning face","😴":"sleeping face","🤤":"drooling face","😪":"sleepy face","😮‍💨":"face with open mouth dash symbol","😵":"dizzy face","😵‍💫":"dizzy face dizzy symbol","🤐":"zipper-mouth face","🥴":"face with uneven eyes and wavy mouth","🤢":"nauseated face","🤮":"face with open mouth vomiting","🤧":"sneezing face","😷":"face with medical mask","🤒":"face with thermometer","🤕":"face with head-bandage","🤑":"money-mouth face","🤠":"face with cowboy hat","😈":"smiling face with horns","👿":"imp","👹":"japanese ogre","👺":"japanese goblin","🤡":"clown face","💩":"pile of poo","👻":"ghost","💀":"skull","☠️":"skull and crossbones","👽":"extraterrestrial alien","👾":"alien monster","🤖":"robot face","🎃":"jack-o-lantern","🫠":"melting face","🫡":"saluting face","🫢":"face with open eyes and hand over mouth","🫤":"face with diagonal mouth","🫥":"dotted line face","🥹":"face holding back tears","✨":"sparkles","🌟":"glowing star","⭐️":"white medium star","💫":"dizzy symbol","💥":"collision symbol","💢":"anger symbol","💦":"splashing sweat symbol","💧":"droplet","💤":"sleeping symbol","💨":"dash symbol","👋":"waving hand","🤚":"raised back of hand","🖐":"raised hand with fingers splayed","✋":"raised hand","🖖":"raised hand with part between middle and ring fingers","👌":"ok hand","🤌":"pinched fingers","🤏":"pinching hand","✌️":"victory hand","🤞":"hand with index and middle fingers crossed","🤟":"i love you hand","🤘":"of the horns","🤙":"call me hand","👈":"white left pointing backhand index","👉":"white right pointing backhand index","👆":"white up pointing backhand index","🖕":"reversed hand with middle finger extended","👇":"white down pointing backhand index","☝️":"white up pointing index","👍":"thumbs up","👎":"thumbs down","✊":"raised fist","👊":"fisted hand","🤛":"left-facing fist","🤜":"right-facing fist","👏":"clapping hands","🙌":"person raising both hands in celebration","🫶":"heart hands","👐":"open hands","🤲":"palms up together","🤝":"handshake","🙏":"person with folded hands","✍️":"writing hand","💅":"nail polish","🤳":"selfie","💪":"flexed biceps","🦾":"mechanical arm","🦵":"leg","🦶":"foot","👂":"ear","🦻":"ear with hearing aid","👃":"nose","🧠":"brain","🫀":"anatomical heart","🫁":"lungs","🦷":"tooth","🦴":"bone","👀":"eyes","👁":"eye","👅":"tongue","👄":"mouth","🫦":"biting lip","💋":"kiss mark","🩸":"drop of blood","👶":"baby","👧":"girl","🧒":"child","👦":"boy","👩":"woman","🧑":"adult","👨":"man","👩‍🦱":"woman emoji component curly hair","🧑‍🦱":"adult emoji component curly hair","👨‍🦱":"man emoji component curly hair","👩‍🦰":"woman emoji component red hair","🧑‍🦰":"adult emoji component red hair","👨‍🦰":"man emoji component red hair","👱‍♀️":"person with blond hair female","👱":"person with blond hair","👱‍♂️":"person with blond hair male","👩‍🦳":"woman emoji component white hair","🧑‍🦳":"adult emoji component white hair","👨‍🦳":"man emoji component white hair","👩‍🦲":"woman emoji component bald","🧑‍🦲":"adult emoji component bald","👨‍🦲":"man emoji component bald","🧔‍♀️":"bearded person female","🧔":"bearded person","🧔‍♂️":"bearded person male","👵":"older woman","🧓":"older adult","👴":"older man","👮‍♀️":"police officer female","👮":"police officer","👮‍♂️":"police officer male","👷‍♀️":"construction worker female","👷":"construction worker","👷‍♂️":"construction worker male","🕵️‍♀️":"sleuth or spy female","🕵️":"sleuth or spy","🕵️‍♂️":"sleuth or spy male","👩‍⚕️":"woman staff of aesculapius","🧑‍⚕️":"adult staff of aesculapius","👨‍⚕️":"man staff of aesculapius","🥷":"ninja","🦸‍♂️":"superhero male","🦸‍♀️":"superhero female","🧛‍♂️":"vampire male","🧛‍♀️":"vampire female","🧙‍♂️":"mage male","🧙‍♀️":"mage female","🧚‍♂️":"fairy male","🧚‍♀️":"fairy female","👼":"baby angel","👸":"princess","🤴":"prince","👰":"bride with veil","🤵":"man in tuxedo","👯‍♀️":"woman with bunny ears female","👯‍♂️":"woman with bunny ears male","💃":"dancer","🕺":"man dancing","🕴":"man in business suit levitating","🧖‍♀️":"person in steamy room female","🧖‍♂️":"person in steamy room male","🧗‍♀️":"person climbing female","🧗‍♂️":"person climbing male","🏇":"horse racing","🏄‍♀️":"surfer female","🏄‍♂️":"surfer male","🐶":"dog face","🐱":"cat face","🐭":"mouse face","🐹":"hamster face","🐰":"rabbit face","🦊":"fox face","🐻":"bear face","🐼":"panda face","🐻‍❄️":"bear face snowflake","🐨":"koala","🐯":"tiger face","🦁":"lion face","🐮":"cow face","🐷":"pig face","🐽":"pig nose","🐸":"frog face","🐵":"monkey face","🙈":"see-no-evil monkey","🙉":"hear-no-evil monkey","🙊":"speak-no-evil monkey","🐒":"monkey","🐔":"chicken","🐧":"penguin","🐦":"bird","🐤":"baby chick","🐣":"hatching chick","🐥":"front-facing baby chick","🦆":"duck","🦅":"eagle","🦉":"owl","🦇":"bat","🐺":"wolf face","🐗":"boar","🐴":"horse face","🦄":"unicorn face","🐝":"honeybee","🪱":"worm","🐛":"bug","🦋":"butterfly","🐌":"snail","🐞":"lady beetle","🐜":"ant","🪰":"fly","🪲":"beetle","🪳":"cockroach","🦟":"mosquito","🦗":"cricket","🕷":"spider","🕸":"spider web","🦂":"scorpion","🐢":"turtle","🐍":"snake","🦎":"lizard","🦖":"t-rex","🦕":"sauropod","🐙":"octopus","🦑":"squid","🦐":"shrimp","🦞":"lobster","🦀":"crab","🐡":"blowfish","🐠":"tropical fish","🐟":"fish","🐬":"dolphin","🐳":"spouting whale","🐋":"whale","🦈":"shark","🦭":"seal","🐊":"crocodile","🐅":"tiger","🐆":"leopard","🦓":"zebra face","🦍":"gorilla","🦧":"orangutan","🦣":"mammoth","🐘":"elephant","🦛":"hippopotamus","🦏":"rhinoceros","🐪":"dromedary camel","🐫":"bactrian camel","🦒":"giraffe face","🦘":"kangaroo","🐃":"water buffalo","🐂":"ox","🐄":"cow","🐎":"horse","🐖":"pig","🐏":"ram","🐑":"sheep","🦙":"llama","🐐":"goat","🦌":"deer","🐕":"dog","🐩":"poodle","🦮":"guide dog","🐕‍🦺":"dog safety vest","🐈":"cat","🐈‍⬛":"cat black large square","🪶":"feather","🐓":"rooster","🦃":"turkey","🦤":"dodo","🦚":"peacock","🦜":"parrot","🕊":"dove of peace","🐇":"rabbit","🦝":"raccoon","🦨":"skunk","🦡":"badger","🦫":"beaver","🦦":"otter","🦥":"sloth","🐾":"paw prints","🐉":"dragon","🐲":"dragon face","🌵":"cactus","🎄":"christmas tree","🌲":"evergreen tree","🌳":"deciduous tree","🌴":"palm tree","🪵":"wood","🌱":"seedling","🌿":"herb","☘️":"shamrock","🍀":"four leaf clover","🪴":"potted plant","🎋":"tanabata tree","🍃":"leaf fluttering in wind","🍂":"fallen leaf","🍁":"maple leaf","🍄":"mushroom","🐚":"spiral shell","🪨":"rock","🌾":"ear of rice","💐":"bouquet","🌷":"tulip","🌹":"rose","🥀":"wilted flower","🪷":"lotus","🌺":"hibiscus","🌸":"cherry blossom","🌼":"blossom","🌻":"sunflower","🌞":"sun with face","🌝":"full moon with face","🌕":"full moon symbol","🌙":"crescent moon","🌎":"earth globe americas","🌍":"earth globe europe-africa","🌏":"earth globe asia-australia","🪐":"ringed planet","⚡️":"high voltage","☄️":"comet","🔥":"fire","🌪":"cloud with tornado","🌈":"rainbow","☀️":"black sun with rays","☁️":"cloud","🌧":"cloud with rain","⛈":"thunder cloud and rain","❄️":"snowflake","☔️":"umbrella with rain drops","🌊":"water wave","🍏":"green apple","🍎":"red apple","🍐":"pear","🍊":"tangerine","🍋":"lemon","🍌":"banana","🍉":"watermelon","🍇":"grapes","🍓":"strawberry","🫐":"blueberries","🍈":"melon","🍒":"cherries","🍑":"peach","🥭":"mango","🍍":"pineapple","🥥":"coconut","🥝":"kiwifruit","🍅":"tomato","🍆":"aubergine","🥑":"avocado","🥦":"broccoli","🥬":"leafy green","🥒":"cucumber","🌶":"hot pepper","🫑":"bell pepper","🌽":"ear of maize","🥕":"carrot","🫒":"olive","🧄":"garlic","🧅":"onion","🥔":"potato","🍠":"roasted sweet potato","🥐":"croissant","🥯":"bagel","🍞":"bread","🥖":"baguette bread","🥨":"pretzel","🧀":"cheese wedge","🥚":"egg","🍳":"cooking","🧈":"butter","🥞":"pancakes","🧇":"waffle","🥓":"bacon","🥩":"cut of meat","🍗":"poultry leg","🍖":"meat on bone","🌭":"hot dog","🍔":"hamburger","🍟":"french fries","🍕":"slice of pizza","🥪":"sandwich","🥙":"stuffed flatbread","🧆":"falafel","🌮":"taco","🌯":"burrito","🫔":"tamale","🥗":"green salad","🥘":"shallow pan of food","🫕":"fondue","🥫":"canned food","🍝":"spaghetti","🍜":"steaming bowl","🍲":"pot of food","🍛":"curry and rice","🍣":"sushi","🍱":"bento box","🥟":"dumpling","🦪":"oyster","🍤":"fried shrimp","🍙":"rice ball","🍚":"cooked rice","🍘":"rice cracker","🍥":"fish cake with swirl de","🥠":"fortune cookie","🥮":"moon cake","🍢":"oden","🍡":"dango","🍧":"shaved ice","🍨":"ice cream","🍦":"soft ice cream","🥧":"pie","🧁":"cupcake","🍰":"shortcake","🎂":"birthday cake","🍮":"custard","🍭":"lollipop","🍬":"candy","🍫":"chocolate bar","🍿":"popcorn","🍩":"doughnut","🍪":"cookie","🌰":"chestnut","🥜":"peanuts","🍯":"honey pot","🥛":"glass of milk","🍼":"baby bottle","🫖":"teapot","☕️":"hot beverage","🍵":"teacup without handle","🧃":"beverage box","🥤":"cup with straw","🧋":"bubble tea","🍶":"sake bottle and cup","🍺":"beer mug","🍻":"clinking beer mugs","🥂":"clinking glasses","🍷":"wine glass","🥃":"tumbler glass","🍸":"cocktail glass","🍹":"tropical drink","🧉":"mate drink","🍾":"bottle with popping cork","🧊":"ice cube","🥄":"spoon","🍴":"fork and knife","🍽":"fork and knife with plate","🥣":"bowl with spoon","🥡":"takeout box","🥢":"chopsticks","🧂":"salt shaker","⚽️":"soccer ball","🏀":"basketball and hoop","🏈":"american football","⚾️":"baseball","🥎":"softball","🎾":"tennis racquet and ball","🏐":"volleyball","🏉":"rugby football","🎱":"billiards","🏓":"table tennis paddle and ball","🏸":"badminton racquet and shuttlecock","🥅":"goal net","⛳️":"flag in hole","🪁":"kite","🏹":"bow and arrow","🎣":"fishing pole and fish","🤿":"diving mask","🥊":"boxing glove","🥋":"martial arts uniform","🛹":"skateboard","🛼":"roller skate","🎿":"ski and ski boot","🏂":"snowboarder","🏋️‍♀️":"weight lifter female","🏋️":"weight lifter","🏋️‍♂️":"weight lifter male","🤺":"fencer","🧘‍♀️":"person in lotus position female","🏄":"surfer","🏊‍♀️":"swimmer female","🤽‍♀️":"water polo female","🚣":"rowboat","🚵‍♀️":"mountain bicyclist female","🚴‍♀️":"bicyclist female","🏆":"trophy","🥇":"first place medal","🥈":"second place medal","🥉":"third place medal","🏅":"sports medal","🎖":"military medal","🎫":"ticket","🎟":"admission tickets","🎪":"circus tent","🎭":"performing arts","🎨":"artist palette","🎬":"clapper board","🎤":"microphone","🎧":"headphone","🎼":"musical score","🎹":"musical keyboard","🥁":"drum with drumsticks","🎷":"saxophone","🎺":"trumpet","🎸":"guitar","🎻":"violin","🎲":"game die","♟️":"black chess pawn","🎯":"direct hit","🎳":"bowling","🎮":"video game","🎰":"slot machine","🧩":"jigsaw puzzle piece","📱":"mobile phone","💻":"personal computer","⌨️":"keyboard","🖥":"desktop computer","🖨️":"printer","🖱️":"three button mouse","🕹️":"joystick","💽":"minidisc","💾":"floppy disk","💿":"optical disc","📀":"dvd","📷":"camera","📸":"camera with flash","📹":"video camera","🎥":"movie camera","📽":"film projector","🎞":"film frames","📞":"telephone receiver","☎️":"black telephone","📺":"television","📻":"radio","🎙":"studio microphone","🧭":"compass","⏱":"stopwatch","⏲":"timer clock","⏰":"alarm clock","🕰":"mantelpiece clock","⌛️":"hourglass","⏳":"hourglass with flowing sand","📡":"satellite antenna","🔋":"battery","🔌":"electric plug","💡":"electric light bulb","🔦":"electric torch","🕯️":"candle","🧯":"fire extinguisher","🛢️":"oil drum","💸":"money with wings","💵":"banknote with dollar","💴":"banknote with yen","💶":"banknote with euro","💷":"banknote with pound","🪙":"coin","💰":"money bag","💳":"credit card","💎":"gem stone","⚖️":"scales","🪜":"ladder","🧰":"toolbox","🪛":"screwdriver","🔧":"wrench","🔨":"hammer","⚒":"hammer and pick","🛠":"hammer and wrench","⛏️":"pick","🪚":"carpentry saw","🔩":"nut and bolt","⚙️":"gear","🧱":"brick","⛓":"chains","🧲":"magnet","🔫":"pistol","💣":"bomb","🧨":"firecracker","🔪":"hocho","🗡️":"dagger knife","⚔️":"crossed swords","🛡️":"shield","🚬":"smoking symbol","⚰️":"coffin","🪦":"headstone","⚱️":"funeral urn","🏺":"amphora","🔮":"crystal ball","📿":"prayer beads","🧿":"nazar amulet","💈":"barber pole","⚗️":"alembic","🔭":"telescope","🔬":"microscope","🕳️":"hole","🩹":"adhesive bandage","🩺":"stethoscope","💊":"pill","💉":"syringe","🧬":"dna double helix","🦠":"microbe","🧫":"petri dish","🧪":"test tube","🌡":"thermometer","🧹":"broom","🪠":"plunger","🧺":"basket","🧻":"roll of paper","🚽":"toilet","🚰":"potable water symbol","🚿":"shower","🛁":"bathtub","🛀":"bath","🧼":"bar of soap","🪥":"toothbrush","🪒":"razor","🧽":"sponge","🪣":"bucket","🧴":"lotion bottle","🔔":"bell","🔑":"key","🗝":"old key","🚪":"door","🪑":"chair","🛋️":"couch and lamp","🛏️":"bed","🛌":"sleeping accommodation","🧸":"teddy bear","🪆":"nesting dolls","🖼️":"frame with picture","🪞":"mirror","🪟":"window","🛍":"shopping bags","🛒":"shopping trolley","🎁":"wrapped present","🎈":"balloon","🎏":"carp streamer","🎀":"ribbon","🪄":"magic wand","🪅":"pinata","🎊":"confetti ball","🎉":"party popper","🎎":"japanese dolls","🏮":"izakaya lantern","🎐":"wind chime","🧧":"red gift envelope","✉️":"envelope","📩":"envelope with downwards arrow above","📨":"incoming envelope","📧":"e-mail symbol","💌":"love letter","📥":"inbox tray","📤":"outbox tray","📦":"package","🏷️":"label","📪":"closed mailbox with lowered flag","📫":"closed mailbox with raised flag","📬":"open mailbox with raised flag","📭":"open mailbox with lowered flag","📮":"postbox","📯":"postal horn","📜":"scroll","📃":"page with curl","📄":"page facing up","🔖":"bookmark","🧾":"receipt","📊":"bar chart","📈":"chart with upwards trend","📉":"chart with downwards trend","🗒️":"spiral note pad","🗓":"spiral calendar pad","📆":"tear-off calendar","📅":"calendar","🗑️":"wastebasket","📇":"card index","🗃️":"card file box","🗳️":"ballot box with ballot","🗄️":"file cabinet","📋":"clipboard","📁":"file folder","📂":"open file folder","🗂️":"card index dividers","📰":"newspaper","🗞":"rolled-up newspaper","📓":"notebook","📔":"notebook with decorative cover","📒":"ledger","📕":"closed book","📗":"green book","📘":"blue book","📙":"orange book","📚":"books","📖":"open book","📍":"round pushpin","🔗":"link symbol","📎":"paperclip","🖇":"linked paperclips","📐":"triangular ruler","📏":"straight ruler","🧮":"abacus","📌":"pushpin","✂️":"black scissors","🖊️":"lower left ballpoint pen","🖋️":"lower left fountain pen","✒️":"black nib","🖌️":"lower left paintbrush","🖍️":"lower left crayon","📝":"memo","✏️":"pencil","🔍":"left-pointing magnifying glass","🔎":"right-pointing magnifying glass","🔏":"lock with ink pen","🔐":"closed lock with key","🔒":"lock","🔓":"open lock"};
const entries =[];
const seen = new Set();
for(const category of getChatEmojiCategories()){
for(const emoji of category.emojis){
if(!emoji || seen.has(emoji))continue;
seen.add(emoji);
const name = searchNames[emoji]|| '';
entries.push({emoji,keywords:normalizeChatEmojiSearch([emoji,name,category.title].join(' '))});
}
}
return(chatEmojiSearchEntries = entries);
}
function buildEmojiPicker(background = false){
if(isEmojiPickerBuilt || document.getElementById('chat-input-emoji-picker'))return;
if(!background &&((window.matchMedia && window.matchMedia('(max-width: 768px)').matches)|| window.innerWidth <= 768)){
const btn = document.getElementById('btn-emoji-picker');
if(btn)btn.style.display = 'none';
}
const picker = document.createElement('div');
picker.id = 'chat-input-emoji-picker';
picker.setAttribute('aria-hidden','true');
const navHtml =['<div class="chat-emoji-nav">'];
const contentHtml =['<div id="emoji-content-area">'];
const rasterMetrics =[];
let categoryTop = 0;
const initialRasterDpr = getChatEmojiRasterDpr();
const initialRasterWidth = Math.max(1,Math.round(CHAT_EMOJI_CANVAS_WIDTH_PX * initialRasterDpr));
getChatEmojiCategories().forEach((cat,catIndex)=>{
const rowCount = Math.max(1,Math.ceil(cat.emojis.length / CHAT_EMOJI_COLUMNS));
const gridHeight =(rowCount * CHAT_EMOJI_CELL_HEIGHT_PX)+(Math.max(0,rowCount - 1)* CHAT_EMOJI_GAP_PX);
const categoryHeight = CHAT_EMOJI_TITLE_BLOCK_PX + gridHeight;
const canvasId = 'chat-emoji-canvas-' + catIndex;
navHtml.push('<i class="' + cat.icon + ' chat-emoji-nav-item" data-emoji-category-index="' + catIndex + '" title="' + cat.title + '"></i>');
contentHtml.push('<div id="' + cat.id + '" class="chat-emoji-category" style="contain-intrinsic-size:' + categoryHeight + 'px"><div class="chat-emoji-category-title">' + cat.title + '</div><div class="chat-emoji-canvas-grid" style="height:' + gridHeight + 'px"><canvas id="' + canvasId + '" class="chat-emoji-canvas" width="' + initialRasterWidth + '" height="' + Math.max(1,Math.round(gridHeight * initialRasterDpr)) + '" style="width:' + CHAT_EMOJI_CANVAS_WIDTH_PX + 'px;height:' + gridHeight + 'px" aria-label="' + cat.title + ' emojis"></canvas><span class="chat-emoji-hover-preview" aria-hidden="true"><span class="chat-emoji-hover-glyph"></span></span></div></div>');
rasterMetrics.push({cat,catIndex,canvasId,categoryTop,gridHeight,rowCount,ready:false,canvas:null,hover:null});
categoryTop += categoryHeight + CHAT_EMOJI_CATEGORY_GAP_PX;
});
navHtml.push('</div>');
contentHtml.push('<div class="chat-emoji-category chat-emoji-results" id="cat-emoji-results"><div class="chat-emoji-category-title">Search results</div><div class="chat-emoji-canvas-grid"><canvas id="chat-emoji-canvas-search" class="chat-emoji-canvas" aria-label="Emoji search results"></canvas><span class="chat-emoji-hover-preview" aria-hidden="true"><span class="chat-emoji-hover-glyph"></span></span></div><div class="chat-emoji-search-empty">No emojis found</div></div>');
contentHtml.push('</div>');
picker.innerHTML = '<label class="chat-emoji-search"><i class="fas fa-search" aria-hidden="true"></i><input id="chat-emoji-search-input" type="search" placeholder="Search emojis..." aria-label="Search emojis" autocomplete="off" spellcheck="false"></label>' + navHtml.join('')+ contentHtml.join('');
const chatInput = document.getElementById('chat-input');
if(!chatInput)return;
document.body.appendChild(picker);
const contentArea = document.getElementById('emoji-content-area');
const searchInput = picker.querySelector('#chat-emoji-search-input');
const searchResults = picker.querySelector('#cat-emoji-results');
const nav = picker.querySelector('.chat-emoji-nav');
const navItems = nav ? Array.from(nav.querySelectorAll('[data-emoji-category-index]')):[];
let activeNavIndex = -1;
let emojiNavSyncFrame = 0;
const setEmojiNavActive = function(index){
if(!navItems.length)return;
const nextIndex = Math.max(0,Math.min(navItems.length - 1,Number(index)|| 0));
if(nextIndex === activeNavIndex)return;
if(activeNavIndex >= 0 && navItems[activeNavIndex])navItems[activeNavIndex].classList.remove('is-scroll-active');
if(navItems[nextIndex])navItems[nextIndex].classList.add('is-scroll-active');
activeNavIndex = nextIndex;
};
const syncEmojiNavToScroll = function(){
emojiNavSyncFrame = 0;
if(!contentArea || !rasterMetrics.length || contentArea.classList.contains('is-searching'))return;
const marker = contentArea.scrollTop + 10;
let nextIndex = 0;
for(let i = 1;i < rasterMetrics.length;i++){
if(rasterMetrics[i].categoryTop <= marker)nextIndex = i;
else break;
}
setEmojiNavActive(nextIndex);
};
const scheduleEmojiNavSync = function(){
if(emojiNavSyncFrame)return;
emojiNavSyncFrame = requestAnimationFrame(syncEmojiNavToScroll);
};
rasterMetrics.forEach(metric =>{
metric.canvas = document.getElementById(metric.canvasId);
metric.hover = metric.canvas && metric.canvas.parentElement ? metric.canvas.parentElement.querySelector('.chat-emoji-hover-preview'):null;
metric.hoverGlyph = metric.hover ? metric.hover.querySelector('.chat-emoji-hover-glyph'):null;
if(metric.canvas)metric.canvas.__emojiRasterMetric = metric;
});
const resultCanvas = picker.querySelector('#chat-emoji-canvas-search');
const searchMetric ={cat:{emojis:[]},catIndex:-1,canvasId:'chat-emoji-canvas-search',categoryTop:0,gridHeight:CHAT_EMOJI_CELL_HEIGHT_PX,rowCount:1,ready:false,canvas:resultCanvas,hover:searchResults.querySelector('.chat-emoji-hover-preview')};
searchMetric.hoverGlyph = searchMetric.hover.querySelector('.chat-emoji-hover-glyph');
if(resultCanvas)resultCanvas.__emojiRasterMetric = searchMetric;
const rasterQueue =[];
let rasterHandle = 0;
let rasterScheduleKind = '';
let rasterWarmRequested = false;
const canDrawEmojiRaster =()=> !document.hidden &&(picker.classList.contains('is-open') ? !contentArea.classList.contains('is-searching'):canWarmChatEmojiPicker());
const cancelEmojiRasterSchedule = function(){
if(!rasterScheduleKind)return;
if(rasterScheduleKind === 'frame')cancelAnimationFrame(rasterHandle);
else if(rasterScheduleKind === 'idle')cancelIdleCallback(rasterHandle);
else clearTimeout(rasterHandle);
rasterHandle = 0;
rasterScheduleKind = '';
};
const scheduleEmojiRasterBatch = function(){
if(!rasterQueue.length || !canDrawEmojiRaster()){cancelEmojiRasterSchedule();return;}
const active = picker.classList.contains('is-open')&& rasterQueue[0].urgent;
const kind = active ? 'frame':(typeof requestIdleCallback === 'function' && typeof cancelIdleCallback === 'function' ? 'idle':'timer');
if(rasterScheduleKind === kind)return;
cancelEmojiRasterSchedule();
rasterScheduleKind = kind;
const run =(deadline)=>{
rasterHandle = 0;
rasterScheduleKind = '';
if(!rasterQueue.length || !canDrawEmojiRaster())return;
if(kind === 'idle' && deadline.timeRemaining()< 2){scheduleEmojiRasterBatch();return;}
const job = rasterQueue[0];
const metric = job.metric;
const canvas = metric.canvas;
const started = performance.now();
const budget = kind === 'idle' ? Math.min(4,deadline.timeRemaining()):(kind === 'frame' ? 6:3);
if(!job.ctx){
const dpr = getChatEmojiRasterDpr();
// Category geometry is initialized in detached markup. Only change backing
// dimensions if the actual DPR changed before this first drawing batch.
const pixelWidth = Math.max(1,Math.round(CHAT_EMOJI_CANVAS_WIDTH_PX * dpr));
const pixelHeight = Math.max(1,Math.round(metric.gridHeight * dpr));
if(canvas.width !== pixelWidth)canvas.width = pixelWidth;
if(canvas.height !== pixelHeight)canvas.height = pixelHeight;
const ctx = canvas.getContext('2d',{alpha:true,desynchronized:true})|| canvas.getContext('2d');
if(!ctx){
rasterQueue.shift();metric.drawing = false;metric.rasterUnavailable = true;
scheduleEmojiRasterBatch();return;
}
ctx.setTransform(dpr,0,0,dpr,0,0);
ctx.clearRect(0,0,CHAT_EMOJI_CANVAS_WIDTH_PX,metric.gridHeight);
ctx.font = '22px "Segoe UI Emoji", "Apple Color Emoji", "Noto Color Emoji", sans-serif';
ctx.textAlign = 'center';
ctx.textBaseline = 'middle';
job.ctx = ctx;
}
let drawn = 0;
while(job.index < metric.cat.emojis.length && drawn < 24 &&(drawn === 0 || performance.now()- started < budget)){
const index = job.index++;
const emoji = metric.cat.emojis[index];
const row = Math.floor(index / CHAT_EMOJI_COLUMNS);
const col = index % CHAT_EMOJI_COLUMNS;
if(emoji)job.ctx.fillText(emoji,(col * CHAT_EMOJI_COLUMN_STEP_PX)+(CHAT_EMOJI_CELL_WIDTH_PX / 2),(row * CHAT_EMOJI_ROW_STEP_PX)+(CHAT_EMOJI_CELL_HEIGHT_PX / 2));
drawn++;
}
if(job.index >= metric.cat.emojis.length){
rasterQueue.shift();
metric.drawing = false;
metric.ready = true;
canvas.dataset.emojiRasterReady = '1';
if(rasterMetrics.every(item => item.ready)){
picker.dataset.emojiRasterWarm = '1';
picker.__emojiRasterWarmComplete = true;
}
}
scheduleEmojiRasterBatch();
};
if(kind === 'frame')rasterHandle = requestAnimationFrame(run);
else if(kind === 'idle')rasterHandle = requestIdleCallback(run);
else rasterHandle = setTimeout(run,40);
};
const rasterizeEmojiCategory = function(metric,urgent = true){
if(!metric || metric.ready || metric.rasterUnavailable || !metric.canvas)return false;
const existing = metric.drawing ? rasterQueue.findIndex(job => job.metric === metric):-1;
if(existing >= 0){
if(urgent){
const job = rasterQueue[existing];
job.urgent = true;
if(existing > 0){rasterQueue.splice(existing,1);rasterQueue.unshift(job);}
}
}else{
metric.drawing = true;
const job ={metric,urgent,index:0,ctx:null};
if(urgent)rasterQueue.unshift(job);
else rasterQueue.push(job);
}
scheduleEmojiRasterBatch();
return true;
};
const translatedEmojiQueries = new Map();
let emojiSearchTimer = 0;
let emojiFilterTimer = 0;
let emojiSearchVersion = 0;
let emojiRasterFrame = 0;
const searchEmpty = searchResults.querySelector('.chat-emoji-search-empty');
const searchGrid = searchResults.querySelector('.chat-emoji-canvas-grid');
const cancelSearchRender = function(){
if(emojiRasterFrame)cancelAnimationFrame(emojiRasterFrame);
emojiRasterFrame = 0;
searchGrid.style.pointerEvents = '';
};
const emojiMatchCache = new Map();
const findEmojiMatches = function(query){
const cached = emojiMatchCache.get(query);
if(cached){
emojiMatchCache.delete(query);
emojiMatchCache.set(query,cached);
return cached.entries.map(entry => entry.emoji);
}
const terms = query.split(/\s+/).filter(Boolean);
let candidates = getChatEmojiSearchEntries();
for(const result of emojiMatchCache.values()){
if(result.entries.length < candidates.length &&
result.terms.every(prior => terms.some(term => term.includes(prior))))candidates = result.entries;
}
const entries =[];
for(const entry of candidates){
if(terms.every(term => entry.keywords.includes(term)))entries.push(entry);
}
emojiMatchCache.set(query,{terms,entries});
if(emojiMatchCache.size > 16)emojiMatchCache.delete(emojiMatchCache.keys().next().value);
return entries.map(entry => entry.emoji);
};
const drawSearchResults = function(matches){
cancelSearchRender();
searchGrid.style.pointerEvents = 'none';
const canvas = searchMetric.canvas;
if(!canvas)return;
const rows = Math.max(1,Math.ceil(matches.length / CHAT_EMOJI_COLUMNS));
const gridHeight =(rows * CHAT_EMOJI_CELL_HEIGHT_PX)+(Math.max(0,rows - 1)* CHAT_EMOJI_GAP_PX);
const dpr = Math.max(1,Math.min(Number(window.devicePixelRatio)|| 1,CHAT_EMOJI_RASTER_DPR_MAX));
const buffer = document.createElement('canvas');
buffer.width = Math.max(1,Math.round(CHAT_EMOJI_CANVAS_WIDTH_PX * dpr));
buffer.height = Math.max(1,Math.round(gridHeight * dpr));
const bufferCtx = buffer.getContext('2d',{alpha:true})|| buffer.getContext('2d');
if(!bufferCtx)return;
bufferCtx.setTransform(dpr,0,0,dpr,0,0);
bufferCtx.font = '22px "Segoe UI Emoji", "Apple Color Emoji", "Noto Color Emoji", sans-serif';
bufferCtx.textAlign = 'center';
bufferCtx.textBaseline = 'middle';
let index = 0;
const version = emojiSearchVersion;
const drawBatch = function(){
emojiRasterFrame = 0;
if(version !== emojiSearchVersion || !picker.classList.contains('is-open'))return;
const started = performance.now();
const until = Math.min(index + 48,matches.length);
let drawn = 0;
for(;index < until &&(drawn === 0 || performance.now()- started < 6);index++,drawn++){
const row = Math.floor(index / CHAT_EMOJI_COLUMNS);
const col = index % CHAT_EMOJI_COLUMNS;
bufferCtx.fillText(matches[index],(col * CHAT_EMOJI_COLUMN_STEP_PX)+(CHAT_EMOJI_CELL_WIDTH_PX / 2),(row * CHAT_EMOJI_ROW_STEP_PX)+(CHAT_EMOJI_CELL_HEIGHT_PX / 2));
}
if(index < matches.length){
emojiRasterFrame = requestAnimationFrame(drawBatch);
return;
}
canvas.width = buffer.width;
canvas.height = buffer.height;
canvas.style.width = CHAT_EMOJI_CANVAS_WIDTH_PX + 'px';
canvas.style.height = gridHeight + 'px';
const ctx = canvas.getContext('2d',{alpha:true})|| canvas.getContext('2d');
if(!ctx)return;
ctx.setTransform(1,0,0,1,0,0);
ctx.drawImage(buffer,0,0);
searchGrid.style.height = gridHeight + 'px';
searchGrid.style.pointerEvents = '';
searchMetric.cat.emojis = matches;
searchMetric.rowCount = rows;
searchMetric.gridHeight = gridHeight;
searchMetric.pointerRect = null;
searchMetric.ready = true;
canvas.dataset.emojiRasterReady = '1';
searchResults.classList.remove('is-empty');
contentArea.scrollTop = 0;
};
emojiRasterFrame = requestAnimationFrame(drawBatch);
};
const updateEmojiSearch = function(rawValue,translatedQuery = '',pending = false){
const query = normalizeChatEmojiSearch(rawValue);
contentArea.classList.toggle('is-searching',!!query);
scheduleEmojiRasterBatch();
if(!query){
cancelSearchRender();
searchResults.classList.remove('is-empty');
contentArea.scrollTop = 0;
syncEmojiNavToScroll();
return[];
}
const matches = findEmojiMatches(query);
const translated = normalizeChatEmojiSearch(translatedQuery);
if(translated && translated !== query){
const found = new Set(matches);
for(const emoji of findEmojiMatches(translated))if(!found.has(emoji)){found.add(emoji);matches.push(emoji);}
}
if(searchEmpty)searchEmpty.textContent = pending ? 'Searching...':'No emojis found';
if(!matches.length){
cancelSearchRender();
searchMetric.cat.emojis =[];
searchMetric.ready = false;
searchMetric.pointerRect = null;
searchResults.classList.add('is-empty');
contentArea.scrollTop = 0;
return matches;
}
const current = searchMetric.cat.emojis;
if(searchMetric.ready && current.length === matches.length && matches.every((emoji,i)=> emoji === current[i]))return matches;
drawSearchResults(matches);
return matches;
};
const searchEmojis = function(){
const version = ++emojiSearchVersion;
clearTimeout(emojiFilterTimer);
clearTimeout(emojiSearchTimer);
cancelSearchRender();
const rawQuery = String(searchInput && searchInput.value || '').trim();
if(!rawQuery){updateEmojiSearch('');return;}
const cacheKey = rawQuery.normalize('NFC').toLowerCase();
const enabled = typeof window.isInterfaceAutoTranslateEnabled === 'function' && window.isInterfaceAutoTranslateEnabled();
const cached = translatedEmojiQueries.get(cacheKey);
const language = typeof window.getInterfaceTranslationTargetLang === 'function' ? window.getInterfaceTranslationTargetLang():navigator.language || 'en';
const canTranslate = enabled &&(rawQuery.length > 1 || rawQuery.charCodeAt(0)> 127)&& typeof requestChatTranslation === 'function';
emojiFilterTimer = setTimeout(function(){
if(version !== emojiSearchVersion || !picker.classList.contains('is-open'))return;
const matches = updateEmojiSearch(rawQuery,enabled ?(cached || ''):'');
if(!canTranslate || cached !== undefined ||(matches.length && /^en(?:-|$)/i.test(language)))return;
if(!matches.length && searchEmpty)searchEmpty.textContent = 'Searching...';
emojiSearchTimer = setTimeout(function(){
if(version !== emojiSearchVersion || !picker.classList.contains('is-open'))return;
requestChatTranslation(rawQuery,'en').then(function(result){
const translated = normalizeChatEmojiSearch(result && result.text);
translatedEmojiQueries.set(cacheKey,translated);
if(translatedEmojiQueries.size > 64)translatedEmojiQueries.delete(translatedEmojiQueries.keys().next().value);
if(version === emojiSearchVersion && picker.classList.contains('is-open'))updateEmojiSearch(rawQuery,window.isInterfaceAutoTranslateEnabled()? translated:'');
}).catch(function(){
if(version === emojiSearchVersion && picker.classList.contains('is-open')&& searchEmpty)searchEmpty.textContent = 'No emojis found';
});
},280);
},70);
};
if(searchInput){
searchInput.addEventListener('input',function(){hideEmojiHover();searchEmojis();});
searchInput.addEventListener('keydown',function(event){
if(event.key === 'Escape'){
event.preventDefault();
event.stopPropagation();
if(searchInput.value){searchInput.value = '';searchEmojis();}
else closeSharedChatEmojiPicker();
}
});
}
picker.__resetEmojiPicker = function(){
++emojiSearchVersion;
clearTimeout(emojiFilterTimer);
clearTimeout(emojiSearchTimer);
cancelSearchRender();
if(searchInput)searchInput.value = '';
contentArea.classList.remove('is-searching');
searchResults.classList.remove('is-empty');
contentArea.scrollTop = 0;
setEmojiNavActive(0);
scheduleEmojiRasterBatch();
};
const scheduleEmojiRasterWarm = function(){
if(!rasterWarmRequested){
rasterWarmRequested = true;
for(const metric of rasterMetrics)rasterizeEmojiCategory(metric,false);
}
scheduleEmojiRasterBatch();
};
const metricFromCanvas = function(canvas){
if(!canvas)return null;
if(canvas.__emojiRasterMetric)return canvas.__emojiRasterMetric;
const index = Math.max(0,Number(String(canvas.id || '').replace('chat-emoji-canvas-',''))|| 0);
return rasterMetrics[index]|| null;
};
const getEmojiCellFromPointer = function(metric,event,forceRect = false){
if(!metric || !metric.canvas || !event)return null;
if(forceRect || !metric.pointerRect)metric.pointerRect = metric.canvas.getBoundingClientRect();
const rect = metric.pointerRect;
if(!rect || !rect.width || !rect.height)return null;
const scaleX = CHAT_EMOJI_CANVAS_WIDTH_PX / rect.width;
const scaleY = metric.gridHeight / rect.height;
const x =(event.clientX - rect.left)* scaleX;
const y =(event.clientY - rect.top)* scaleY;
if(x < 0 || y < 0 || x >= CHAT_EMOJI_CANVAS_WIDTH_PX || y >= metric.gridHeight)return null;
const col = Math.floor(x / CHAT_EMOJI_COLUMN_STEP_PX);
const row = Math.floor(y / CHAT_EMOJI_ROW_STEP_PX);
if(col < 0 || col >= CHAT_EMOJI_COLUMNS || row < 0 || row >= metric.rowCount)return null;
if((x -(col * CHAT_EMOJI_COLUMN_STEP_PX))>= CHAT_EMOJI_CELL_WIDTH_PX)return null;
if((y -(row * CHAT_EMOJI_ROW_STEP_PX))>= CHAT_EMOJI_CELL_HEIGHT_PX)return null;
const index =(row * CHAT_EMOJI_COLUMNS)+ col;
const emoji = metric.cat.emojis[index]|| '';
if(!emoji)return null;
return{emoji,row,col};
};
let activeHoverMetric = null;
let activeHoverCellKey = '';
const hideEmojiHover = function(metric = activeHoverMetric){
if(metric && metric.hover && metric.hover.classList.contains('is-visible'))metric.hover.classList.remove('is-visible');
if(!metric || metric === activeHoverMetric){activeHoverMetric = null;activeHoverCellKey = '';}
};
let syncEmojiPointerObservers = ()=>{};
if(contentArea){
let emojiHoverFrame = 0;
let pendingEmojiHover = null;
const invalidateEmojiPointerRects = function(){
for(let i = 0;i < rasterMetrics.length;i++)rasterMetrics[i].pointerRect = null;
searchMetric.pointerRect = null;
};
const renderEmojiHoverFrame = function(){
emojiHoverFrame = 0;
const pending = pendingEmojiHover;
pendingEmojiHover = null;
if(!pending||!picker.classList.contains('is-open'))return;
const metric = metricFromCanvas(pending.canvas);
const cell = getEmojiCellFromPointer(metric,pending);
if(!metric || !cell || !metric.hover){hideEmojiHover();return;}
if(activeHoverMetric && activeHoverMetric !== metric)hideEmojiHover(activeHoverMetric);
const cellKey = `${cell.row}:${cell.col}:${cell.emoji}`;
if(activeHoverMetric === metric && activeHoverCellKey === cellKey && metric.hover.classList.contains('is-visible'))return;
activeHoverMetric = metric;
activeHoverCellKey = cellKey;
const hoverGlyph = metric.hoverGlyph;
if(hoverGlyph && hoverGlyph.textContent !== cell.emoji)hoverGlyph.textContent = cell.emoji;
const nextLeft =(cell.col * CHAT_EMOJI_COLUMN_STEP_PX)+ 'px';
const nextTop =(cell.row * CHAT_EMOJI_ROW_STEP_PX)+ 'px';
if(metric.hover.style.left !== nextLeft)metric.hover.style.left = nextLeft;
if(metric.hover.style.top !== nextTop)metric.hover.style.top = nextTop;
if(!metric.hover.classList.contains('is-visible'))metric.hover.classList.add('is-visible');
};
contentArea.addEventListener('scroll',function(){
invalidateEmojiPointerRects();hideEmojiHover();scheduleEmojiNavSync();
if(!contentArea.classList.contains('is-searching')){
const top = contentArea.scrollTop,bottom = top + contentArea.clientHeight + 120;
for(const metric of rasterMetrics){
if(metric.categoryTop > bottom)break;
if(!metric.ready && metric.categoryTop + metric.gridHeight >= top)rasterizeEmojiCategory(metric);
}
}
},{passive:true});
contentArea.addEventListener('pointermove',function(event){
if(event.pointerType && event.pointerType !== 'mouse' && event.pointerType !== 'pen')return;
const canvas = event.target && event.target.closest ? event.target.closest('.chat-emoji-canvas'):null;
pendingEmojiHover = canvas ?{canvas,clientX:event.clientX,clientY:event.clientY}:null;
if(!canvas){hideEmojiHover();return;}
if(!emojiHoverFrame)emojiHoverFrame = requestAnimationFrame(renderEmojiHoverFrame);
},{passive:true});
contentArea.addEventListener('pointerleave',function(){
pendingEmojiHover = null;
if(emojiHoverFrame)cancelAnimationFrame(emojiHoverFrame);
emojiHoverFrame = 0;
hideEmojiHover();
},{passive:true});
let emojiPointerObserversActive=false,emojiPointerResizeObserver=null;
syncEmojiPointerObservers = function(active){
if(emojiPointerObserversActive===active)return;
emojiPointerObserversActive=active;
invalidateEmojiPointerRects();
if(active){
window.addEventListener('resize',invalidateEmojiPointerRects,{passive:true});
if(typeof ResizeObserver==='function'){
emojiPointerResizeObserver ||= new ResizeObserver(invalidateEmojiPointerRects);
emojiPointerResizeObserver.observe(contentArea);
}
}else{
window.removeEventListener('resize',invalidateEmojiPointerRects);
emojiPointerResizeObserver?.disconnect();
pendingEmojiHover=null;
if(emojiHoverFrame)cancelAnimationFrame(emojiHoverFrame);
emojiHoverFrame=0;
hideEmojiHover();
}
};
const pickEmoji = function(event){
if(event.button !== undefined && event.button !== 0)return;
const canvas = event.target && event.target.closest ? event.target.closest('.chat-emoji-canvas'):null;
const metric = metricFromCanvas(canvas);
const cell = getEmojiCellFromPointer(metric,event,true);
if(!cell)return;
event.preventDefault();
if(picker.dataset.inputTarget === 'direct')insertDirectEmoji(cell.emoji);
else if(picker.dataset.inputTarget === 'social' && typeof window.psnSocialInsertEmoji === 'function')window.psnSocialInsertEmoji(cell.emoji);
else insertEmojiToInput(cell.emoji);
};
if(window.PointerEvent)contentArea.addEventListener('pointerdown',pickEmoji);
else contentArea.addEventListener('mousedown',pickEmoji);
}
if(nav && contentArea){
nav.addEventListener('click',function(event){
const target = event.target && event.target.closest ? event.target.closest('[data-emoji-category-index]'):null;
if(!target)return;
const targetIndex = Math.max(0,Number(target.getAttribute('data-emoji-category-index'))|| 0);
const metric = rasterMetrics[targetIndex];
if(!metric)return;
if(searchInput && searchInput.value){
searchInput.value = '';
searchEmojis();
}
setEmojiNavActive(targetIndex);
if(!metric.ready)rasterizeEmojiCategory(metric);
if(typeof playUiClick === 'function')playUiClick();
contentArea.scrollTop = Math.max(0,metric.categoryTop);
});
}
const emojiOpenObserver = new MutationObserver(()=>{
const active=picker.classList.contains('is-open');
syncEmojiPointerObservers(active);
if(active){
if(rasterMetrics[0]&& !rasterMetrics[0].ready)rasterizeEmojiCategory(rasterMetrics[0]);
}else{
for(const job of rasterQueue)job.urgent = false;
}
scheduleEmojiRasterWarm();
});
emojiOpenObserver.observe(picker,{attributes:true,attributeFilter:['class']});
document.addEventListener('visibilitychange',scheduleEmojiRasterBatch);
picker.__emojiRasterMetrics = rasterMetrics;
picker.__syncEmojiCategoryNav = syncEmojiNavToScroll;
setEmojiNavActive(0);
picker.__ensureEmojiRasterReady = scheduleEmojiRasterWarm;
picker.__prioritizeEmojiRaster =()=>{
if(rasterMetrics[0]&& !rasterMetrics[0].ready)rasterizeEmojiCategory(rasterMetrics[0]);
scheduleEmojiRasterWarm();
};
isEmojiPickerBuilt = true;
scheduleEmojiRasterWarm();
}
window.__psnBuildEmojiPicker=buildEmojiPicker;
})();
