## RESUMEN

Las arquitecturas distribuidas son ampliamente utilizadas en sistemas 
tecnológicos modernos por su agilidad, escalabilidad y resiliencia. Para mantener 
altos niveles de disponibilidad y eficiencia, resulta esencial implementar 
mecanismos de observabilidad orientados a la detección temprana de fallos y 
anomalías. 
En esta investigación se analiza el uso de modelos de aprendizaje profundo para la 
detección de anomalías sobre trazas centralizadas de un sistema distribuido, 
describiendo cuatro familias arquitectónicas para la detección de anomalías sobre 
series temporales multivariadas, y entrenando un modelo relacionado a cada 
familia, con el fin de realizar una comparativa analizando las capacidades que 
puede brindar cada familia a la observabilidad de arquitecturas complejas. 
Para el entrenamiento y evaluación de los modelos se crea un banco experimental 
enfocado en simular diferentes configuraciones de sistemas distribuidos con 
escenarios de comportamiento controlados evitando las limitaciones de los 
benchmarks existentes y definiendo una metodología replicable.


## JUSTIFICACIÓN Y DESCRIPCIÓN DEL PROBLEMA 
En arquitecturas computacionales distribuidas un sistema se divide en servicios y componentes   
pequeños e independientes, cada uno con una función específica y comunicándose entre sí 
mediante diversos protocolos. Esto permite desarrollar, desplegar y escalar cada componente por 
separado, logrando sistemas más flexibles, escalables y resilientes. Sin embargo, esta 
independencia trae nuevos desafíos: mayor complejidad del ecosistema, costos de 
operación más altos, posibles problemas de latencia entre servicios y una observabilidad 
más difícil. 
La metodología actual para la observabilidad de sistemas informáticos se enfoca en 
actividades reactivas ante incidentes, evaluando la problemática y corrigiendo errores lo 
más pronto posible desde la detección de una anomalía. En este escenario, los sistemas 
informáticos pueden conllevar comportamientos con tendencias en sus trazas y métricas. 
Para el campo de la observabilidad esto es fundamental, ya que posibilita el entrenamiento 
de modelos de aprendizajes profundo que matemáticamente relacionen todas las variables 
e interacciones entre componentes y funcionen como base para la detección anticipada de 
caída general del sistema o degradación en su comportamiento.  
El estado actual y la constante evolución de la Inteligencia Artificial abre nuevas 
oportunidades en el campo del monitoreo y la observabilidad para sistemas distribuidos. 
Diferentes investigaciones han demostrado que el uso de algoritmos de Aprendizaje 
profundo permite la detección de anomalías sobre series temporales multivariadas. Se 
analizarán cuatro familias:  Autoencoders, VAE (Autoencoder Variacional) /Generativos, 
GNN Espaciotemporales y Transformers, entrando en detalle en su funcionamiento, 
diferentes variaciones de arquitectura y sus metodologías de evaluación, con el fin de 
analizar en qué medida estos modelos son capaces de determinar el comportamiento de un 
sistema distribuido, teniendo en cuenta la correlación entre sus diferentes componentes y 
los fallos que se propagan. Con esto se plantea la pregunta de ¿Qué arquitectura de 
aprendizaje profundo sobre series temporales multivariadas detecta mejor las anomalías en 
el comportamiento de un sistema distribuido de microservicios, y bajo qué condiciones? 
Aunque la literatura ofrece diversos benchmarks enfocados en microservicios, estos 
carecen del entorno de ejecución dinámico necesario para la experimentación. La creación 
de un banco experimental se realiza con el fin de integrar un ground truth(verdad de 
referencia) verificable, con series temporales bajo carga sostenida y una topología 
parametrizable. Bajo estas condiciones es posible aislar el efecto estructural en el 
desempeño de los modelos de aprendizaje profundos a evaluar y probar su eficacia y 
eficiencia ante anomalías contextuales y puntuales. 
El presente proyecto propone una metodología replicable, que describe técnicas para la 
recolección y visualización de trazas, y añade técnicas de aprendizaje profundo para 
anticipar comportamientos anómalos y generar predicciones sobre el sistema.  

## OBJETIVOS 
1.1  Objetivo general 
Comparar arquitecturas de aprendizaje profundo para la detección de anomalías en 
sistemas distribuidos, identificando las condiciones bajo las cuales cada familia 
arquitectónica ofrece capacidades diferenciales de observabilidad.  

2.2   Objetivos específicos 
1.2.1. Diseñar e implementar un banco experimental reproducible y parametrizable 
que simule arquitecturas distribuidas con escenarios de comportamiento controlados, 
soportado por un pipeline de captura, almacenamiento y consulta de trazas estructuradas 
que sirva como origen de datos para el entrenamiento y evaluación de modelos. 
1.2.2. Entrenar arquitecturas de aprendizaje profundo basadas en Autoencoders, 
VAE/Generativos, GNN Espaciotemporales y Transformers, para la detección de 
anomalías en series temporales multivariadas definiendo un marco comparativo para 
determinar su desempeño y los escenarios del banco experimental que mejor capturan. 
1.2.3. Determinar si el volumen de datos históricos disponibles para entrenamiento 
constituye una variable significativa en el desempeño de detección de anomalías, 
comparando el comportamiento de cada arquitectura bajo horizontes de entrenamiento 
cortos, medios y largos. 
1.2.4. Evaluar el comportamiento de cada modelo ante arquitecturas de sistemas de diferente complejidad y
hacer una comparativa del tiempo de detección de anomalía que cada uno requiere.