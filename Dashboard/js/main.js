
const modules = [
{ name:"Jurídico", elementIndex:0, weight:25, endpoint:"data/juridico.json" },
{ name:"Fiscal", elementIndex:1, weight:25, endpoint:"data/fiscal.json" },
{ name:"Administrativo", elementIndex:2, weight:25, endpoint:"data/administrativo.json" },
{ name:"Compliance", elementIndex:3, weight:25, endpoint:"data/compliance.json" }
];
const progressBar = document.getElementById('progress-bar');
const loadingText = document.getElementById('loading-text');
const moduleListItems = document.querySelectorAll('.module-item');

async function fetchModuleData(endpoint){
  try{
    const response = await fetch(endpoint);
    const json = await response.json();
    return { data: json.data, source: json.source };
  } catch(e){
    return { data: Array.from({length:6},()=>Math.floor(Math.random()*20)), source:"Simulado" };
  }
}

const chart1 = new Chart(document.getElementById('chart1').getContext('2d'), { type:'bar', data:{labels:['Jan','Feb','Mar','Apr','May','Jun'], datasets:[{label:'Jurídico', data:[0,0,0,0,0,0], backgroundColor:'#003366'}]} });
const chart2 = new Chart(document.getElementById('chart2').getContext('2d'), { type:'line', data:{labels:['Jan','Feb','Mar','Apr','May','Jun'], datasets:[{label:'Fiscal', data:[0,0,0,0,0,0], borderColor:'#FFD700', fill:false, tension:0.3}]} });
const chartJuridico = new Chart(document.getElementById('chart-juridico').getContext('2d'), { type:'bar', data:{labels:['Jan','Feb','Mar','Apr','May','Jun'], datasets:[{label:'Jurídico', data:[0,0,0,0,0,0], backgroundColor:'#003366'}]} });
const chartFiscal = new Chart(document.getElementById('chart-fiscal').getContext('2d'), { type:'line', data:{labels:['Jan','Feb','Mar','Apr','May','Jun'], datasets:[{label:'Fiscal', data:[0,0,0,0,0,0], borderColor:'#FFD700', fill:false, tension:0.3}]} });
const chartAdmin = new Chart(document.getElementById('chart-admin').getContext('2d'), { type:'bar', data:{labels:['Jan','Feb','Mar','Apr','May','Jun'], datasets:[{label:'Administrativo', data:[0,0,0,0,0,0], backgroundColor:'#003366'}]} });
const chartCompliance = new Chart(document.getElementById('chart-compliance').getContext('2d'), { type:'line', data:{labels:['Jan','Feb','Mar','Apr','May','Jun'], datasets:[{label:'Compliance', data:[0,0,0,0,0,0], borderColor:'#FFD700', fill:false, tension:0.3}]} });

function updateChart(endpoint,data,source){
  if(endpoint.includes('juridico')){ chart1.data.datasets[0].data=data; chartJuridico.data.datasets[0].data=data; chart1.update(); chartJuridico.update(); document.getElementById('source1').textContent="Fonte: "+source; document.getElementById('source-juridico').textContent="Fonte: "+source; }
  if(endpoint.includes('fiscal')){ chart2.data.datasets[0].data=data; chartFiscal.data.datasets[0].data=data; chart2.update(); chartFiscal.update(); document.getElementById('source2').textContent="Fonte: "+source; document.getElementById('source-fiscal').textContent="Fonte: "+source; }
  if(endpoint.includes('administrativo')){ chartAdmin.data.datasets[0].data=data; chartAdmin.update(); document.getElementById('source-admin').textContent="Fonte: "+source; }
  if(endpoint.includes('compliance')){ chartCompliance.data.datasets[0].data=data; chartCompliance.update(); document.getElementById('source-compliance').textContent="Fonte: "+source; }
}

setInterval(()=>{ modules.forEach(m=>fetchModuleData(m.endpoint).then(res=>updateChart(m.endpoint,res.data,res.source))); },5000);

document.querySelectorAll('nav a').forEach(tab=>{ tab.addEventListener('click',()=>{ document.querySelectorAll('nav a').forEach(t=>t.classList.remove('active')); tab.classList.add('active'); const selected = tab.getAttribute('data-tab'); document.querySelectorAll('.tab-content').forEach(tc=>tc.classList.remove('active')); document.getElementById('tab-'+selected).classList.add('active'); }); });
modules.forEach(m=>fetchModuleData(m.endpoint).then(res=>updateChart(m.endpoint,res.data,res.source)));
