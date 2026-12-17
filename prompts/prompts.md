1. **Planificación y desarrollo de la práctica**

> No tenemos experiencia reciente con Kafka, Docker, Railway, bases de datos y GitHub. Analiza el enunciado de la práctica y guíanos en su desarrollo paso a paso. Ayúdanos a definir la arquitectura, repartir las tareas, establecer el orden de implementación e identificar los requisitos que debemos cumplir.

2. **Diseño de la base de datos**

> Diseña una base de datos para el sistema Water Management Network a partir de los requisitos del enunciado. Define las entidades, atributos, relaciones, claves primarias y foráneas, y genera un diagrama entidad-relación que represente su estructura.

3. **Diseño del protocolo de comunicación**

> Diseña un protocolo de comunicación mediante sockets para permitir la interacción entre los distintos componentes del sistema (Central, Monitor, Engines y operarios). Define los tipos de mensajes, su estructura, los parámetros necesarios y los mecanismos de validación y gestión de errores. Ten en cuenta que debe ser coherente con la arquitectura general de la práctica.

4. **Implementación de la lógica de negocio e integración con Kafka**

> Guíanos en el desarrollo de la lógica de negocio de la Central y de su integración con Apache Kafka. Define las responsabilidades de cada componente, los topics necesarios, los mensajes que deben intercambiarse y cómo gestionar las notificaciones y los cambios de estado. Explica las decisiones técnicas para que podamos implementar y comprender el funcionamiento.

5. **Auditoría y revisión del código**

> Realiza una auditoría de los códigos que te adjuntamos, buscando errores funcionales, problemas de integración, inconsistencias entre módulos y posibles mejoras. Comprueba especialmente que se respeten los protocolos de comunicación, que las operaciones sobre la base de datos sean coherentes y que los distintos componentes funcionen correctamente entre sí. Justifica los cambios propuestos.

6. **Integración, depuración y pruebas del sistema**

> Estamos integrando los distintos componentes del sistema y hemos encontrado errores. Analiza los códigos, trazas de ejecución y logs que te proporcionamos para identificar el origen de los problemas. Propón correcciones justificadas y establece pruebas funcionales para verificar las comunicaciones, el registro de operarios, las solicitudes de riego, la detección de fugas y la recuperación ante reinicios.

7. **Diseño del panel web de la Central**

> Diseña un panel web para la Central a partir de la información disponible en la base de datos y de la lógica de negocio implementada. Debe permitir visualizar el estado de las estaciones, los riegos y los operarios, además de ofrecer las funcionalidades de gestión necesarias. Debe integrarse con el backend existente y ser compatible con el despliegue en Railway.

8. **Configuración y despliegue de la arquitectura**

> Guíanos en la configuración y el despliegue del sistema mediante Docker y Docker Compose, y en su posterior publicación en Railway. Explica cómo configurar los contenedores, las dependencias, las variables de entorno, los puertos, las direcciones de conexión y la persistencia de datos. Si Railway no está disponible, analiza alternativas de despliegue en AWS EC2 teniendo en cuenta las limitaciones de recursos y costes.

9. **Documentación y automatización de la ejecución**

> Revisa la documentación del repositorio y propón mejoras para que la instalación, configuración y ejecución de la práctica sean claras. Documenta cómo lanzar los distintos componentes desde diferentes máquinas y revisa los scripts de automatización para facilitar las pruebas y la ejecución del sistema.

10. **UML**

> Realiza un UML que represente los códigos que te proporcionamos y sus dependencias.

---

## Práctica 2: API REST y seguridad

Para la Práctica 2 usamos la IA como apoyo para planificar, programar, probar y, sobre todo, entender cada parte antes de la defensa. Le pedimos siempre que explicara qué cambiaba, dónde y por qué, y que no tomara decisiones sin preguntarnos. Las operaciones de Git (commits, pulls y pushes) las hicimos siempre nosotros.

11. **Planificación de la Práctica 2**

> Analiza el enunciado y la guía de corrección de la Práctica 2 y compáralos con lo que ya tenemos de la Práctica 1. Dinos qué módulos nuevos hay que crear (WM_Registry, API_Central, Front y WM_W), qué cambia en los existentes, en qué orden conviene hacerlo y cómo repartirlo entre los dos según nuestro documento de reparto (Hugo: seguridad y despliegue; Zahra: API REST y auditoría). Explica cada decisión: tenemos que poder defender cualquier línea en la corrección.

12. **WM_Registry y certificados**

> Diseña WM_Registry como una API REST sobre HTTPS para dar de alta, renovar, consultar y dar de baja estaciones. Los clientes deben autenticarse, el token que se entrega a la estación tiene que caducar y no queremos guardarlo en claro. Explícanos cómo generar el certificado, qué es la clave pública y la privada, dónde va cada una y cómo probar la API con Postman.

13. **Autenticación de las estaciones y cifrado simétrico**

> Las estaciones tienen que autenticarse en WM_Central con el token del Registry por un canal seguro, y después todos los mensajes entre Central y cada estación deben ir cifrados con una clave simétrica distinta por estación, que Central pueda revocar. Propón el algoritmo y justifícalo, explica cómo se entrega la clave al Monitor y al Engine, y cómo detectamos que las claves no coinciden aunque no haya ningún riego en marcha.

14. **API_Central y Front**

> Diseña API_Central para que el Front y WM_W no hablen directamente con WM_Central, y para que la caída de uno no afecte al otro. Define los endpoints, quién puede usar cada uno y cómo se pasan las órdenes del Front (parar un riego) a Central. El Front debe poder abrirse en varios navegadores a la vez y mostrar el estado, los errores y la auditoría.

15. **WM_W y OpenWeather**

> Implementa la oficina meteorológica: consulta OpenWeather cada 4 segundos para la ubicación de cada estación, avisa a API_Central de heladas o lluvia y permite cambiar las ciudades sin reiniciar, desde un menú o editando un fichero. Explícanos los límites del plan gratuito y qué pasa si OpenWeather o API_Central no responden.

16. **Auditoría**

> Diseña la auditoría que pide el enunciado: qué eventos registrar, con qué campos (fecha, origen, quién, IP, acción y nivel) y dónde guardarlos para que la puedan escribir varios módulos y consultarla el Front. ¿Cómo obtenemos la IP de un operario si sus mensajes llegan por Kafka?

17. **Despliegue en AWS y lanzadores**

> Adapta el compose.yml y los lanzadores de la Práctica 1 a los módulos nuevos: certificados, claves en el .env y nunca en el código ni en GitHub, puertos del Security Group y la IP pública de la EC2, que cambia en cada arranque. En el laboratorio solo podemos usar Docker.

18. **Pruebas y correcciones**

> Comprueba que está todo subido, haz las pruebas de la guía de corrección de principio a fin y arregla lo que falle, explicándonos cada fallo antes de cambiar nada. Dinos qué commits tenemos que hacer.

> (En el laboratorio) Al pulsar [5] en el Engine para simular la clave incorrecta, el sistema nos sigue dejando iniciar un riego. Si Central no entiende a la estación, ¿qué cifrado había? Explícanos qué pasa y corrígelo.

> (Repasando la caída de servicios) Al hacer `docker compose stop broker` y volver a arrancarlo, CENTRAL se recupera, pero el FO y el Engine no: el FO no recibe el final de su riego y no puede pedir otro. Nos puede pedir que paremos cualquier servicio en la defensa. ¿Por qué pasa? Arréglalo, pruébalo antes parando el broker y dinos qué pruebas repetir por si el cambio afecta a otras cosas.

> Ya se reconectan, pero durante la caída del broker la estación siguió regando los 120 s y el FO recibió dos resúmenes (1.3 L según CENTRAL y 10.8 L según la estación). ¿Por qué no cuadran? Arréglalo y pásanos las pruebas nuevas.

19. **Comprensión y Teoría**

> Explícanos con teoría todo lo que hace el programa: qué API expone cada módulo, quién se conecta a quién, cómo se cifra cada conexión, qué es un certificado digital, los topics de Kafka y los grupos de consumo. Corrige nuestras respuestas cuando nos equivoquemos.

> ¿El Monitor con Central va solo con TLS, o con TLS y Fernet? ¿El Diffie-Hellman no lo puede leer cualquiera que tenga la clave pública? ¿Por qué usamos a la vez un group_id propio y el id de la estación delante del mensaje?

20. **Revisión de la memoria**

> Revisa nuestra memoria con el código: dinos qué no coincide con lo que hace el programa o qué falta, y explícanos las dudas que nos han surgido al leerla.
