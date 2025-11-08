<!DOCTYPE html>
<html lang="pt-BR">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>IABS Dashboard Auto-refresh</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
<style>
body { font-family: Arial, sans-serif; margin:0; background:#f0f4f8; display:flex; height:100vh; overflow:hidden; }
nav { width:220px; background:#003366; color:#fff; display:flex; flex-direction:column; padding-top:20px; }
nav h2 { text-align:center; margin-bottom:30px; font-size:18px; }
nav a { color:#fff; text-decoration:none; padding:12px 20px; margin:5px 0; border-radius:8px; transition:background 0.3s; cursor:pointer; }
nav a:hover, nav a.active { background:#FFD700; color:#003366; }
.main { flex:1; padding:30px; display:flex; flex-direction:column; overflow-y:auto; }
header { width:100%; display:flex; justify-content:flex-end; margin-bottom:20px; }
header img { width:150px; height:auto; }
h1 { color:#003366; margin-bottom:20px; }
.progress-bar-bg { width:100%; background:#ddd; border-radius:25px; overflow:hidden; height:25px; margin-bottom:20px; }
.progress-bar-fill { height:100%; width:0; background:linear-gradient(90deg,#003366,#FFD700); border-radius:25px; text-align:center; color:#fff; line-height:25px; font-weight:bold; transition:width 0.3s ease; }
.module-list { list-style:none; padding:0; width:100%; display:flex; flex-wrap:wrap; gap:10px; margin-bottom:10px; }
.module-item { display:flex; align-items:center; font-size:16px; color:#003366; background:#e0e7ff; padding:10px 15px; border-radius:10px; flex:1 1 calc(50% - 10px); cursor:pointer; transition: background 0.3s; }
.module-item:hover { background:#cfd9ff; }
.module-item img { width:24px; height:24px; margin-right:10px; }
.checkmark { display:none; color:#28a745; margin-left:auto; font-weight:bold; }
.module-item.completed .checkmark { display:inline-block; }
#loading-text { color:#003366; font-size:16px; margin-bottom:10px; }
.dashboard { display:flex; flex-wrap:wrap; gap:20px; margin-bottom:20px; }
.chart-box { background:#fff; border-radius:10px; padding:20px; flex:1 1 45%; box-shadow:0 5px 15px rgba(0,0,0,0.1); }
.data-source { color:#003366; font-size:14px; margin-bottom:15px; }
.filters { margin-bottom:15px; display:flex; gap:10px; }
.filters select { padding:5px; border-radius:5px; border:1px solid #ccc; }
.tab-content { display:none; }
.tab-content.active { display:block; }
</style>
</head>
<body>

<nav>
<h2>Menu IABS</h2>
<a class="active" data-tab="dashboard">Dashboard</a>
<a data-tab="juridico">Jurídico</a>
<a data-tab="fiscal">Fiscal</a>
<a data-tab="administrativo">Administrativo</a>
<a data-tab="compliance">Compliance</a>
<a data-tab="config">Configurações</a>
</nav>

<div class="main">
<header>
<img src="https://via.placeholder.com/150x50?text=AuroraStarChain" alt="AuroraStarChain Logo">
</header>

<div id="tab-dashboard" class="tab-content active">
<h1>Dashboard Geral</h1>
<div class="progress-bar-bg">
<div class="progress-bar-fill" id="progress-bar">0%</div>
</div>
<ul class="module-list" id="module-list">
<li class="module-item" data-module="juridico"><img src="https://img.icons8.com/ios-filled/50/003366/law.png"/>Jurídico <span class="checkmark">✔</span></li>
<li class="module-item" data-module="fiscal"><img src="https://img.icons8.com/ios-filled/50/003366/calculator.png"/>Fiscal <span class="checkmark">✔</span></li>
<li class="module-item" data-module="administrativo"><img src="https://img.icons8.com/ios-filled/50/003366/clipboard.png"/>Administrativo <span class="checkmark">✔</span></li>
<li class="module-item" data-module="compliance"><img src="https://img.icons8.com/ios-filled/50/003366/shield.png"/>Compliance <span class="checkmark">✔</span></li>
</ul>
<div id="loading-text">Iniciando carregamento...</div>
<div class="dashboard">
<div class="chart-box">
<p class="data-source" id="source1">Fonte: ---</p>
<canvas id="chart1"></canvas>
</div>
<div class="chart-box">
<p class="data-source" id="source2">Fonte: ---</p>
<canvas id="chart2"></canvas>
</div>
</div>
</div>

<div id="tab-juridico" class="tab-content">
<h1>Módulo Jurídico</h1>
<div class="filters">
<label>Filtrar mês: <select id="juridico-filter">
<option value="all">Todos</option>
<option value="Jan">Jan</option>
<option value="Feb">Feb</option>
<option value="Mar">Mar</option>
<option value="Apr">Apr</option>
<option value="May">May</option>
<option value="Jun">Jun</option>
</select></label>
</div>
<p class="data-source" id="source-juridico">Fonte: ---</p>
<canvas id="chart-juridico"></canvas>
</div>

<div id="tab-fiscal" class="tab-content">
<h1>Módulo Fiscal</h1>
<div class="filters">
<label>Filtrar mês: <select id="fiscal-filter">
<option value="all">Todos</option>
<option value="Jan">Jan</option>
<option value="Feb">Feb</option>
<option value="Mar">Mar</option>
<option value="Apr">Apr</option>
<option value="May">May</option>
<option value="Jun">Jun</option>
</select></label>
</div>
<p class="data-source" id="source-fiscal">Fonte: ---</p>
<canvas id="chart-fiscal"></canvas>
</div>

<div id="tab-administrativo" class="tab-content">
<h1>Módulo Administrativo</h1>
<p class="data-source" id="source-admin">Fonte: ---</p>
<canvas id="chart-admin"></canvas>
</div>

<div id="tab-compliance" class="tab-content">
<h1>Módulo Compliance</h1>
<p class="data-source" id="source-compliance">Fonte: ---</p>
<canvas id="chart-compliance"></canvas>
</div>

<div id="tab-config" class="tab-content">
<h1>Configurações</h1>
<p>Aqui podem ficar opções de configuração do sistema.</p>
</div>

<script type="module">
interface Module { name:string; elementIndex:number; weight:number; endpoint:string; }

const modules: Module[] = [
{ name:"Jurídico", elementIndex:0, weight:25, endpoint:"/api/juridico" },
{ name:"Fiscal", elementIndex:1, weight:25, endpoint:"/api/fiscal" },
{ name:"Administrativo", elementIndex:2, weight:25, endpoint:"/api/administrativo" },
{ name:"Compliance", elementIndex:3, weight:25, endpoint:"/api/compliance" }
];

let progress=0;
let currentModule=0;
const progressBar = document.getElementById('progress-bar') as HTMLDivElement;
const loadingText = document.getElementById('loading-text') as HTMLDivElement;
const moduleListItems = document.querySelectorAll('.module-item');

// Fetch com fallback simulado
async function fetchModuleData(endpoint:string):Promise<{data:number[],source:string}>{
try {
const response = await fetch(endpoint);
if(!response.ok) throw new Error("Falha no endpoint");
const data = await response.json();
return {data,source:"Real"};
}catch{
const dataSim = Array.from({length:6},()=>Math.floor(Math.random()*20));
return {data:dataSim,source:"Simulado (erro)"};
}
}

// Inicializa gráficos
const chart1 = new Chart((document.getElementById('chart1') as HTMLCanvasElement).getContext('2d')!,{type:'bar',data:{labels:['Jan','Feb','Mar','Apr','May','Jun'],datasets:[{label:'Jurídico',data:[0,0,0,0,0,0],backgroundColor:'#003366'}]}});
const chart2 = new Chart((document.getElementById('chart2') as HTMLCanvasElement).getContext('2d')!,{type:'line',data:{labels:['Jan','Feb','Mar','Apr','May','Jun'],datasets:[{label:'Fiscal',data:[0,0,0,0,0,0],borderColor:'#FFD700',fill:false,tension:0.3}]}});
const chartJuridico = new Chart((document.getElementById('chart-juridico') as HTMLCanvasElement).getContext('2d')!,{type:'bar',data:{labels:['Jan','Feb','Mar','Apr','May','Jun'],datasets:[{label:'Jurídico',data:[0,0,0,0,0,0],backgroundColor:'#003366'}]}});
const chartFiscal = new Chart((document.getElementById('chart-fiscal') as HTMLCanvasElement).getContext('2d')!,{type:'line',data:{labels:['Jan','Feb','Mar','Apr','May','Jun'],datasets:[{label:'Fiscal',data:[0,0,0,0,0,0],borderColor:'#FFD700',fill:false,tension:0.3}]}});
const chartAdmin = new Chart((document.getElementById('chart-admin') as HTMLCanvasElement).getContext('2d')!,{type:'bar',data:{labels:['Jan','Feb','Mar','Apr','May','Jun'],datasets:[{label:'Administrativo',data:[0,0,0,0,0,0],backgroundColor:'#003366'}]}});
const chartCompliance = new Chart((document.getElementById('chart-compliance') as HTMLCanvasElement).getContext('2d')!,{type:'line',data:{labels:['Jan','Feb','Mar','Apr','May','Jun'],datasets:[{label:'Compliance',data:[0,0,0,0,0,0],borderColor:'#FFD700',fill:false,tension:0.3}]}});

// Atualiza gráfico e fonte
function updateChart(endpoint:string,data:number[],source:string){
if(endpoint.includes('juridico')){chart1.data.datasets![0].data=data; chartJuridico.data.datasets![0].data=data; chart1.update(); chartJuridico.update(); document.getElementById('source1')!.textContent="Fonte: "+source; document.getElementById('source-juridico')!.textContent="Fonte: "+source;}
if(endpoint.includes('fiscal')){chart2.data.datasets![0].data=data; chartFiscal.data.datasets![0].data=data; chart2.update(); chartFiscal.update(); document.getElementById('source2')!.textContent="Fonte: "+source; document.getElementById('source-fiscal')!.textContent="Fonte: "+source;}
if(endpoint.includes('administrativo')){chartAdmin.data.datasets![0].data=data; chartAdmin.update(); document.getElementById('source-admin')!.textContent="Fonte: "+source;}
if(endpoint.includes('compliance')){chartCompliance.data.datasets![0].data=data; chartCompliance.update(); document.getElementById('source-compliance')!.textContent="Fonte: "+source;}
}

// Carrega módulos com barra de progresso
function loadModule(){
if(currentModule<modules.length){
const module=modules[currentModule];
let moduleProgress=0;
function animateModule(){
if(moduleProgress<module.weight){
const increment=Math.floor(Math.random()*5)+1;
moduleProgress+=increment;if(moduleProgress>module.weight) moduleProgress=module.weight;
progress+=increment;if(progress>100) progress=100;
progressBar.style.width=progress+'%';
progressBar.textContent=Math.floor(progress)+'%';
loadingText.textContent=`Carregando ${module.name}...`;
setTimeout(animateModule,200);
}else{
moduleListItems[module.elementIndex].classList.add('completed');
fetchModuleData(module.endpoint).then(res=>{
updateChart(module.endpoint,res.data,res.source);
currentModule++;loadModule();
});
}
}
animateModule();
}else{
progressBar.style.width='100%';
progressBar.textContent='100%';
loadingText.textContent="Todos os módulos carregados! Dashboard pronto.";
}
}

loadModule();

// Atualização automática a cada 5s
setInterval(()=>{modules.forEach(m=>fetchModuleData(m.endpoint).then(res=>updateChart(m.endpoint,res.data,res.source)));},5000);

// Tabs
document.querySelectorAll('nav a').forEach(tab=>{
tab.addEventListener('click',()=>{
document.querySelectorAll('nav a').forEach(t=>t.classList.remove('active'));
tab.classList.add('active');
const selected = tab.getAttribute('data-tab');
document.querySelectorAll('.tab-content').forEach(tc=>tc.classList.remove('active'));
document.getElementById('tab-'+selected)?.classList.add('active');
});
});

// Filtros
(document.getElementById('juridico-filter') as HTMLSelectElement).addEventListener('change',(e)=>{
const val=(e.target as HTMLSelectElement).value; simulateFilter(chartJuridico,val,document.getElementById('source-juridico')!);
});
(document.getElementById('fiscal-filter') as HTMLSelectElement).addEventListener('change',(e)=>{
const val=(e.target as HTMLSelectElement).value; simulateFilter(chartFiscal,val,document.getElementById('source-fiscal')!);
});
function simulateFilter(chart:any,month:string,sourceElem:HTMLElement){
if(month==='all'){chart.data.datasets[0].data=Array.from({length:6},()=>Math.floor(Math.random()*20)); sourceElem.textContent="Fonte: Simulado (filtro)";}
else{const idx=chart.data.labels.indexOf(month); chart.data.datasets[0].data=chart.data.labels.map((l:string,i:number)=>i===idx?Math.floor(Math.random()*20):0); sourceElem.textContent="Fonte: Simulado (filtro)";}
chart.update();
}

// Clique nos módulos
moduleListItems.forEach(item=>{item.addEventListener('click',()=>{alert(`Abrindo módulo: ${item.textContent?.trim()}`);});});

</script>
</body>
</html>
