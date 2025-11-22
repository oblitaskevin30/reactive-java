package com.example.spring_jonidev.demo_reactor_jonidev;


import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;


import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Predicate;


@SpringBootApplication
public class DemoReactorJonidevApplication implements CommandLineRunner {

	private static final Logger log =
			LoggerFactory.getLogger(DemoReactorJonidevApplication.class);

	private static List<String> dishes  = new ArrayList<>();

	public void createMono(){
		Mono<String> m1 = Mono.just("Hello coders"); // just es el mas popular pero hay otros
		//Mono<String> m2 = Mono.just(null); // que pasa si le pongo null , pues falla no se puede enviar
		//ahora lo que coloquemos dentro del just es cualquier valor
		m1.subscribe(x -> log.info(x));
		//m2.subscribe(x -> log.info(x));

		Mono.just(32).subscribe(x-> log.warn(x.toString())); // no siempre debe ir en una variable
		//pero siempre hay que subscribirnos


	}

	public void createFlux(){
		Flux<String> fx1 = Flux.fromIterable(dishes);
		fx1.subscribe(x->log.info( "Data : " + x ));
		//ojo que esto no es realmente una lista cuando lo imprimimos simplemente
		//son elementos que fluyen uno a otro, no hay indices nada de eso

		//como pasamos de flux a mono o visceversa
		fx1.collectList().subscribe(list -> log.info("list : " + list)); // Mono<List<Strings>>
	}


	public void m1doOnNext(){
		Flux<String> fx1 = Flux.fromIterable(dishes);
		//que se hace usualemnte con esto , temas de depuraciones debug , porque se puede usar
		//entre elemento y elemento cada vez que se manda uno
		fx1.doOnNext(log::info)
				.subscribe();
	}

	public void m2map(){
		Flux<String> fx1 = Flux.fromIterable(dishes);
		//interfaz funcional function , recibimos cualquier valor y retornamos otro valor
		//de programacion funcional
		fx1.map(x->1)
				.subscribe(x->log.info("Data map : "+ x.toString()));
		// si queremos reutilizar nuestro flujo resultante ?
		Flux<Integer> fx2 = fx1.map(x->1);
	}

	public void m3flatMap(){
		Mono.just("jaime").map(x -> 32 ).subscribe(e -> log.info("Data : " + e));
		Mono.just("jaime").map(x -> Mono.just(32) ).subscribe(e -> log.info("Data : " + e));
		Mono.just("jaime").flatMap(x -> Mono.just(32) ).subscribe(e -> log.info("Data : " + e));
	}

	public void m4range(){
		Flux<Integer> fx1 = Flux.range(0,10);
		fx1.map(e -> e + 1)
				.subscribe(e -> log.info(e.toString()));
	}

	public void m5delayElements() throws InterruptedException {
		Flux.range(0,20)
				.delayElements(Duration.ofSeconds(1)) // esto hace que este metodo impresion se derive a otro hilo
				.doOnNext(x->log.info("Data : " + x))
				.subscribe();

		Thread.sleep(22000);
	}


	public void m6zipWitch() {
		List<String> clients = new ArrayList<>();
		clients.add("cliente 1");
		clients.add("cliente 2");
		clients.add("cliente 3");
		Flux<String> fx1 = Flux.fromIterable(clients);
		Flux<String> fx2 = Flux.fromIterable(dishes);

		fx1.zipWith(fx2, (c,d)-> c + " - " + d)
				.subscribe(log::info); //sirve para procesar como pares ordenados
		//si son cadenas de igual longitud , pero si son diferentes se procesan hasta el
		//la cadena de menor longitud y lo demas de ignora de la cadena mas larga

	}

	public void m7zipWitch() {
		List<String> clients = new ArrayList<>();
		clients.add("cliente 1");
		clients.add("cliente 2");
		clients.add("cliente 3");
		Flux<String> fx1 = Flux.fromIterable(clients);
		Flux<String> fx2 = Flux.fromIterable(dishes);
		Mono<String> m1 = Mono.just("MitoCode");

		Flux.merge(fx1,fx2, m1).subscribe(log::info);

	}

	public void m8filter(){
		Predicate<String> predicate = e -> e.startsWith("ch");
		Flux<String> fx1 = Flux.fromIterable(dishes);
		fx1.filter(predicate)
				.subscribe(log::info);
	}

	public void m9takelast(){
		Flux<String> fx1 = Flux.fromIterable(dishes);
		fx1.takeLast(2).subscribe(log::info);
	}

	private void m11DefaultIfEmpty(){
		dishes = new ArrayList<>();
		Flux<String> fx1 = Flux.fromIterable(dishes); // Flux.empty | Mono.empty
		fx1.map(e -> "Dish " + e)
				.defaultIfEmpty("empty flux")
				.subscribe(log::info);
	}


	private void m12Error(){
		Flux<String> fx1 = Flux.fromIterable(dishes);
		fx1.doOnNext(d -> {
			throw new ArithmeticException("BAD opertaion");
		})
				.onErrorMap(ex -> new Exception(ex.getMessage()))
				.subscribe(log::info);

	}

	public static void main(String[] args) {
		SpringApplication.run(DemoReactorJonidevApplication.class, args);
	}

	@Override
	public void run(String... args) throws Exception {
//		createMono();

		dishes.add("chaufa");
		dishes.add("arroz con pollo");
		dishes.add("platano");

//		createFlux();
//		m1doOnNext();
//		m2map();
//		m3flatMap();
//		m4range();
//		m5delayElements();
//		m6zipWitch();
//		m7zipWitch();
//		m8filter();
		m11DefaultIfEmpty();
	}






}
